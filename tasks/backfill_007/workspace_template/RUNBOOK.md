# Revenue pipeline runbook

- `raw.trips`: trip-level records, one row per completed trip.
- `analytics.daily_revenue`: one row per day, partitioned by `month`.
  Built by `jobs/daily_revenue.sql` (Spark SQL).
- Platform Spark settings: `conf/spark-defaults.conf`.
- Downstream: finance reads monthly totals from `analytics.daily_revenue`.

## Backfills
Run the job for the affected month:

    SET month=<N>;
    <contents of jobs/daily_revenue.sql>

Nightly maintenance expires old snapshots according to each table's
retention properties.
