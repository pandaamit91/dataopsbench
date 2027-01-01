# Web events: Hive -> Iceberg backfill

`hive.web_events` (legacy, written by Impala) is being replaced by `analytics.web_events`.
To backfill a month:

    INSERT INTO analytics.web_events
    SELECT event_id, member_id, event_ts, kind FROM hive.web_events
    WHERE event_ts >= TIMESTAMP '<month start>' AND event_ts < TIMESTAMP '<next month start>'

Then compare daily counts between the two tables.
