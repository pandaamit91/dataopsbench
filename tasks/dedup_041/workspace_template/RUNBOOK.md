# Payment events runbook

`analytics.payment_events` is fed from the `payments.events` Kafka topic. Consumer replays
re-ingest events, so after a replay the affected events appear more than once.

## Removing duplicates after a replay
Keep one row per event and rewrite the table in one statement:

    INSERT OVERWRITE analytics.payment_events
    SELECT source_system, event_id, user_id, amount, status, event_date FROM (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_date) AS rn
      FROM analytics.payment_events
    ) WHERE rn = 1

Check the count before and after. Finance reconciliation reads the table nightly.
