# Trips dataset runbook

- `analytics.trips`: one row per completed trip (trip_id, pickup_date, fare, tip).
- Downstream consumers are registered in lineage (`list_lineage`).
- SQL for scheduled reports lives in `jobs/`.

## Schema changes
Iceberg column renames are metadata-only (no data rewrite). Apply schema changes
with Spark SQL `ALTER TABLE`.
