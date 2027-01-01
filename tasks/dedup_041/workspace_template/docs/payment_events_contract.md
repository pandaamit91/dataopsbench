# Data contract: analytics.payment_events (v3, 2026-08-12)

One row per payment event reported by a payment provider.

| Column | Type | Notes |
| --- | --- | --- |
| source_system | STRING | provider: `stripe` or `adyen` (adyen onboarded 2026-08) |
| event_id | BIGINT | provider's event id; unique **within** a source_system |
| user_id | BIGINT | |
| amount | DOUBLE | settlement amount, USD |
| status | STRING | captured, refunded, authorized, failed |
| event_date | DATE | |

**Primary key: (source_system, event_id).** Since v3, event ids from different providers
may collide; v2 and earlier used event_id alone.
