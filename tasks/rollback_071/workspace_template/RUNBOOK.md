# Undoing a bad load

Iceberg keeps every commit as a snapshot. To undo a bad load, roll the table back to the
snapshot before it:

    SELECT snapshot_id, parent_id, committed_at, operation FROM analytics.orders.snapshots
    CALL system.rollback_to_snapshot('analytics.orders', <snapshot before the bad load>)

Then check the affected day's row count and revenue.
