-- Weekly active users dashboard. Owner: growth-analytics.
SELECT date_trunc('week', event_date) AS week, COUNT(DISTINCT user_id) AS wau
FROM analytics.events
GROUP BY 1
