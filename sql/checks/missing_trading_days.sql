-- Weekdays in the last two years with no prices, or suspiciously few, in bronze.
-- Read only. The window ends yesterday (New York time).
--   market closed: the API was asked and returned no prices (a holiday)
--   MISSING:       no prices and no record of the market being closed
--   LOW ROWS:      under 80% of the typical row count, possibly a partial load
WITH today AS (
  SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/New_York')) AS d
),
calendar AS (
  SELECT explode(sequence(add_months(d, -24), date_sub(d, 1), INTERVAL 1 DAY)) AS day
  FROM today
),
loaded AS (
  SELECT trading_date, COUNT(*) AS row_count
  FROM workspace.bronze.daily_prices
  GROUP BY trading_date
),
typical AS (
  SELECT median(row_count) AS typical_rows FROM loaded
),
closed AS (
  SELECT DISTINCT trading_date
  FROM workspace.ops.pipeline_log
  WHERE task IN ('ingest_daily_prices', 'ingest_daily_prices_backfill')
    AND status = 'skipped'
    AND http_status = 200
)
SELECT
  c.day,
  date_format(c.day, 'EEEE') AS weekday,
  CASE
    WHEN l.trading_date IS NOT NULL THEN 'LOW ROWS'
    WHEN x.trading_date IS NOT NULL THEN 'market closed'
    ELSE 'MISSING'
  END AS result,
  l.row_count
FROM calendar AS c
CROSS JOIN typical AS t
LEFT JOIN loaded AS l ON l.trading_date = c.day
LEFT JOIN closed AS x ON x.trading_date = c.day
WHERE dayofweek(c.day) BETWEEN 2 AND 6
  AND (l.trading_date IS NULL OR l.row_count < 0.8 * t.typical_rows)
ORDER BY result, c.day;
