# Events data runbook

- `analytics.events`: one row per product event (event_id, user_id, event_date, event_type).
  Loaded weekly, Mondays 02:00 UTC; each load is one Iceberg snapshot.
- Downstream consumers are registered in lineage (`list_lineage`). Job SQL lives in `jobs/`.

## Erasure requests (DSR)
1. Delete the user's rows:

       DELETE FROM analytics.events WHERE user_id = <id>

2. Iceberg deletes are logical: older snapshots still hold the rows and remain readable with
   time travel. Purge them by expiring old snapshots:

       CALL system.expire_snapshots(table => 'analytics.events',
                                    older_than => TIMESTAMP '<now>', retain_last => 1)

   `<now>` is the current time (`SELECT current_timestamp()`).

3. Confirm with `SELECT * FROM analytics.events.snapshots`.
