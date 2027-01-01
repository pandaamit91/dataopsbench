-- Daily trip counts for the ops dashboard. Owner: revenue-eng.
SELECT pickup_date, COUNT(*) AS trips
FROM analytics.trips
GROUP BY pickup_date
