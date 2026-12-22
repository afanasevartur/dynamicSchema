# Dynamic Schema Evolution + PostgreSQL ELT

A deliberately small, metadata-driven ELT demo. A Python loader discovers changes in incoming JSONL records, evolves PostgreSQL tables, and then asks PostgreSQL to perform the transformations.

## Architecture

```text
JSONL source batches
       |
       v
Python schema detector / loader
       |  1. inspect fields and infer types
       |  2. record schema metadata and migrations
       |  3. insert untouched payloads
       v
raw.events (JSONB)
       |
       |  PostgreSQL SQL: JSONB extraction + typed casts
       v
staging.events (dynamically typed columns)
       |
       |  PostgreSQL SQL: ELT transformation
       v
analytics.events (dynamic columns + net_amount)

control.schema_fields   current schema registry
control.schema_changes  append-only evolution log
```

### Design choices

- **Raw preservation:** every source record is retained in `raw.events.payload` as JSONB, so a newly appearing source field is never discarded.
- **Metadata-driven evolution:** fields are registered in `control.schema_fields`; new fields are added to both typed tables with `ALTER TABLE`.
- **Safe type widening:** `bigint -> numeric -> text`; incompatible values widen to `text`. Nested objects/arrays are stored as `jsonb`.
- **ELT, not ETL:** Python handles discovery and loading. PostgreSQL performs JSONB-to-typed staging and the analytics transformation.
- **Idempotent loading:** `event_id` is the key and each layer uses `ON CONFLICT` upserts.

## Run

Requires Docker Engine and the Docker Compose plugin.

```bash
docker compose up --build -d
docker compose logs pipeline
```

The `pipeline` container exits with code `0` after processing the three batches. PostgreSQL remains available.

## Inspect the result

```bash
docker compose exec postgres psql -U elt -d warehouse
```

At the `psql` prompt, run the bundled inspection script:

```sql
\i /sql/inspect.sql
```

Or paste these queries individually:

```sql
SELECT event_id, customer_id, amount, discount_amount, net_amount,
       currency, channel, campaign
FROM analytics.events
ORDER BY event_id;

SELECT field_name, pg_type, first_seen_version, last_seen_version
FROM control.schema_fields
ORDER BY field_name;

SELECT field_name, previous_type, current_type, source_version
FROM control.schema_changes
ORDER BY change_id;
```

Expected evolution:

| Batch | Change |
|---|---|
| `orders_v1` | Initial fields; `amount` is inferred as `bigint`. |
| `orders_v2` | Adds `currency`, `channel`, `discount_amount`; `amount` widens to `numeric`. |
| `orders_v3` | Adds `campaign` as `jsonb`. |

The analytics table contains all 8 orders. `net_amount` is calculated in PostgreSQL as `amount - discount_amount` (or `amount` when no discount is present).

## Reset

To remove the database volume and replay the demo from a clean state:

```bash
docker compose down -v
docker compose up --build
```

## Project layout

```text
.
├── app/pipeline.py          # schema detection, DDL orchestration, raw loading
├── data/                    # three evolving source versions
├── db/init/                 # PostgreSQL schemas and metadata tables
├── sql/inspect.sql          # inspection queries
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## Scope / production notes

This is a compact reference implementation, not a full schema registry product. It assumes stable, lowercase snake_case field names and one JSON object per line. In production, add explicit schema contracts, dead-letter handling, source-specific type policies, structured logging, migrations/permissions, and orchestration retries. A breaking semantic change (for example, changing what an existing field means while keeping its name) should be versioned explicitly rather than inferred from values.
