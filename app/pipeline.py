from __future__ import annotations

import json
import os
import re
from collections import defaultdict
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://elt:elt_dev_password@localhost:5432/warehouse"
)
DATA_DIR = Path(os.environ.get("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
ALLOWED_TYPES = {"boolean", "bigint", "numeric", "text", "jsonb"}
RESERVED_FIELDS = {"event_id", "net_amount", "transformed_at"}
FIELD_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path.name}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(record, dict):
                raise ValueError(f"{path.name}:{line_number}: each record must be a JSON object")
            event_id = record.get("event_id")
            if event_id is None or str(event_id) == "":
                raise ValueError(f"{path.name}:{line_number}: event_id is required")
            for field in record:
                if field == "event_id":
                    continue
                if not FIELD_PATTERN.fullmatch(field) or field in RESERVED_FIELDS:
                    raise ValueError(f"Unsupported or reserved field name: {field!r}")
            records.append(record)
    return records


def infer_type(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, float):
        return "numeric"
    if isinstance(value, (dict, list)):
        return "jsonb"
    return "text"


def merge_types(previous: str | None, observed: str | None) -> str | None:
    """Monotonic type promotion: bigint -> numeric -> text; incompatible -> text."""
    if observed is None:
        return previous
    if previous is None or previous == observed:
        return observed
    if {previous, observed} <= {"bigint", "numeric"}:
        return "numeric"
    return "text"


def observe_schema(records: list[dict[str, Any]]) -> dict[str, str]:
    values: dict[str, list[Any]] = defaultdict(list)
    for record in records:
        for field, value in record.items():
            if field != "event_id":
                values[field].append(value)

    observed: dict[str, str] = {}
    for field, field_values in values.items():
        inferred: str | None = None
        for value in field_values:
            inferred = merge_types(inferred, infer_type(value))
        if inferred is not None:
            observed[field] = inferred
    return observed


def cast_expression(field: str, pg_type: str) -> sql.Composable:
    key = sql.Literal(field)
    if pg_type == "jsonb":
        return sql.SQL("payload -> {}").format(key)
    if pg_type == "text":
        return sql.SQL("payload ->> {}").format(key)
    if pg_type not in ALLOWED_TYPES:
        raise ValueError(f"Unexpected PostgreSQL type: {pg_type}")
    return sql.SQL("(payload ->> {})::{}").format(key, sql.SQL(pg_type))


def evolve_columns(
    cursor: psycopg.Cursor[Any],
    field_types: dict[str, str],
    previous_types: dict[str, str],
    source_version: str,
) -> None:
    for field, new_type in sorted(field_types.items()):
        old_type = previous_types.get(field)
        if old_type == new_type:
            continue

        for schema_name in ("staging", "analytics"):
            if old_type is None:
                statement = sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} {}").format(
                    sql.Identifier(schema_name),
                    sql.Identifier("events"),
                    sql.Identifier(field),
                    sql.SQL(new_type),
                )
            else:
                # merge_types only allows widening to NUMERIC or TEXT.
                statement = sql.SQL(
                    "ALTER TABLE {}.{} ALTER COLUMN {} TYPE {} USING {}::{}"
                ).format(
                    sql.Identifier(schema_name),
                    sql.Identifier("events"),
                    sql.Identifier(field),
                    sql.SQL(new_type),
                    sql.Identifier(field),
                    sql.SQL(new_type),
                )
            cursor.execute(statement)

        cursor.execute(
            """
            INSERT INTO control.schema_changes
                (field_name, previous_type, current_type, source_version)
            VALUES (%s, %s, %s, %s)
            """,
            (field, old_type, new_type, source_version),
        )

        cursor.execute(
            """
            INSERT INTO control.schema_fields
                (field_name, pg_type, first_seen_version, last_seen_version)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (field_name) DO UPDATE SET
                pg_type = EXCLUDED.pg_type,
                last_seen_version = EXCLUDED.last_seen_version,
                last_seen_at = NOW()
            """,
            (field, new_type, source_version, source_version),
        )

    # Refresh last_seen_version for existing fields that appeared in this batch.
    for field in field_types:
        cursor.execute(
            "UPDATE control.schema_fields SET last_seen_version = %s, last_seen_at = NOW() "
            "WHERE field_name = %s",
            (source_version, field),
        )


def upsert_raw(
    cursor: psycopg.Cursor[Any],
    path: Path,
    source_version: str,
    records: list[dict[str, Any]],
) -> None:
    rows = []
    for record in records:
        payload = {key: value for key, value in record.items() if key != "event_id"}
        rows.append((str(record["event_id"]), path.name, source_version, Jsonb(payload)))

    cursor.executemany(
        """
        INSERT INTO raw.events (event_id, source_file, source_version, payload)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (event_id) DO UPDATE SET
            source_file = EXCLUDED.source_file,
            source_version = EXCLUDED.source_version,
            payload = EXCLUDED.payload,
            ingested_at = NOW()
        """,
        rows,
    )


def load_staging(cursor: psycopg.Cursor[Any], field_types: dict[str, str]) -> None:
    fields = sorted(field_types)
    insert_columns = [sql.Identifier("event_id")] + [sql.Identifier(f) for f in fields]
    select_expressions: list[sql.Composable] = [sql.Identifier("event_id")]
    select_expressions.extend(cast_expression(field, field_types[field]) for field in fields)

    updates = [
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(f), sql.Identifier(f))
        for f in fields
    ]
    updates.append(sql.SQL("transformed_at = NOW()"))

    statement = sql.SQL(
        "INSERT INTO staging.events ({columns}) "
        "SELECT {expressions} FROM raw.events "
        "ON CONFLICT (event_id) DO UPDATE SET {updates}"
    ).format(
        columns=sql.SQL(", ").join(insert_columns),
        expressions=sql.SQL(", ").join(select_expressions),
        updates=sql.SQL(", ").join(updates),
    )
    cursor.execute(statement)


def transform_in_postgres(cursor: psycopg.Cursor[Any], field_types: dict[str, str]) -> None:
    """ELT T: build the analytics model using SQL executed by PostgreSQL."""
    fields = sorted(field_types)
    insert_columns = (
        [sql.Identifier("event_id")]
        + [sql.Identifier(f) for f in fields]
        + [sql.Identifier("net_amount"), sql.Identifier("transformed_at")]
    )
    select_expressions: list[sql.Composable] = [sql.Identifier("event_id")]
    select_expressions.extend(sql.Identifier(f) for f in fields)

    if field_types.get("amount") in {"bigint", "numeric"}:
        amount_expr = sql.SQL("amount::numeric")
        if field_types.get("discount_amount") in {"bigint", "numeric"}:
            discount_expr = sql.SQL("COALESCE(discount_amount::numeric, 0::numeric)")
        else:
            discount_expr = sql.SQL("0::numeric")
        select_expressions.append(sql.SQL("({} - {})").format(amount_expr, discount_expr))
    else:
        select_expressions.append(sql.SQL("NULL::numeric"))
    select_expressions.append(sql.SQL("NOW()"))

    updates = [
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(f), sql.Identifier(f))
        for f in fields
    ]
    updates.extend(
        [
            sql.SQL("net_amount = EXCLUDED.net_amount"),
            sql.SQL("transformed_at = NOW()"),
        ]
    )

    statement = sql.SQL(
        "INSERT INTO analytics.events ({columns}) "
        "SELECT {expressions} FROM staging.events "
        "ON CONFLICT (event_id) DO UPDATE SET {updates}"
    ).format(
        columns=sql.SQL(", ").join(insert_columns),
        expressions=sql.SQL(", ").join(select_expressions),
        updates=sql.SQL(", ").join(updates),
    )
    cursor.execute(statement)


def process_file(conn: psycopg.Connection[Any], path: Path) -> None:
    records = load_jsonl(path)
    if not records:
        print(f"[skip] {path.name}: no records")
        return

    source_version = path.stem.rsplit("_", maxsplit=1)[-1]
    observed = observe_schema(records)

    with conn.cursor() as cursor:
        cursor.execute("SELECT field_name, pg_type FROM control.schema_fields")
        previous_types = dict(cursor.fetchall())

        evolved_types = dict(previous_types)
        for field, observed_type in observed.items():
            promoted = merge_types(evolved_types.get(field), observed_type)
            if promoted is not None:
                evolved_types[field] = promoted

        new_fields = sorted(set(evolved_types) - set(previous_types))
        widened = {
            field: (previous_types[field], evolved_types[field])
            for field in previous_types
            if previous_types[field] != evolved_types[field]
        }

        evolve_columns(
            cursor,
            {field: evolved_types[field] for field in observed},
            previous_types,
            source_version,
        )
        upsert_raw(cursor, path, source_version, records)
        load_staging(cursor, evolved_types)
        transform_in_postgres(cursor, evolved_types)

        cursor.execute("SELECT COUNT(*) FROM raw.events")
        total_rows = cursor.fetchone()[0]

    print(f"\n[source] {path.name}: {len(records)} rows")
    print(f"[schema] new fields: {new_fields or 'none'}")
    print(f"[schema] widened types: {widened or 'none'}")
    print(f"[elt] raw -> staging -> analytics completed; {total_rows} total rows")


def main() -> None:
    files = sorted(DATA_DIR.glob("*.jsonl"))
    if not files:
        raise FileNotFoundError(f"No .jsonl source files found in {DATA_DIR}")

    print("Dynamic Schema Evolution + PostgreSQL ELT")
    print(f"Discovered {len(files)} source batches in {DATA_DIR}")
    with psycopg.connect(DATABASE_URL) as conn:
        for path in files:
            process_file(conn, path)

    print("\n[done] Query analytics.events and control.schema_changes in PostgreSQL.")


if __name__ == "__main__":
    main()
