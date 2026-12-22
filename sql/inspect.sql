-- Final analytical output
SELECT event_id, customer_id, amount, discount_amount, net_amount,
       currency, channel, campaign
FROM analytics.events
ORDER BY event_id;

-- Current discovered schema
SELECT field_name, pg_type, first_seen_version, last_seen_version
FROM control.schema_fields
ORDER BY field_name;

-- Evolution history (includes amount: bigint -> numeric)
SELECT field_name, previous_type, current_type, source_version, changed_at
FROM control.schema_changes
ORDER BY change_id;
