-- Checks for the price load. Read only. Highlight one query and run it by itself.

-- 1. Rows per trading date, with the change from the previous loaded date
WITH daily AS (
  SELECT trading_date, COUNT(*) AS row_count, COUNT(DISTINCT ticker) AS ticker_count
  FROM workspace.bronze.daily_prices
  GROUP BY trading_date
)
SELECT trading_date, row_count, ticker_count,
       row_count - LAG(row_count) OVER (ORDER BY trading_date) AS change_from_previous
FROM daily
ORDER BY trading_date;

-- 2. Every failed attempt, newest first
SELECT started_at, task, trading_date, http_status, error_message, run_id
FROM workspace.ops.pipeline_log
WHERE status = 'failed'
ORDER BY started_at DESC;

-- 3. Dates whose LATEST attempt failed (these still need attention)
SELECT task, trading_date, status, error_message
FROM workspace.ops.pipeline_log
WHERE trading_date IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY task, trading_date ORDER BY started_at DESC) = 1
    AND status = 'failed'
ORDER BY trading_date, task;

-- 4. Log summary by task and status
SELECT task, status, COUNT(*) AS attempts,
       MIN(trading_date) AS first_date, MAX(trading_date) AS last_date
FROM workspace.ops.pipeline_log
GROUP BY task, status
ORDER BY task, status;

-- 5. Warnings and rejected rows recorded by the load
SELECT trading_date, rows_expected, rows_loaded, rows_rejected, warnings
FROM workspace.ops.pipeline_log
WHERE warnings IS NOT NULL OR rows_rejected > 0
ORDER BY trading_date;

-- 6. Reconcile the tables with the file counts. Should return NO rows.
WITH expected AS (
  SELECT trading_date, rows_expected
  FROM workspace.ops.pipeline_log
  WHERE task = 'load_daily_prices' AND status = 'success'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY trading_date ORDER BY started_at DESC) = 1
),
stored AS (
  SELECT trading_date, COUNT(*) AS stored_rows
  FROM (
    SELECT trading_date FROM workspace.bronze.daily_prices
    UNION ALL
    SELECT trading_date FROM workspace.bronze.daily_prices_rejects
  )
  GROUP BY trading_date
)
SELECT trading_date, e.rows_expected, s.stored_rows
FROM expected e
FULL OUTER JOIN stored s USING (trading_date)
WHERE NOT (e.rows_expected <=> s.stored_rows)
ORDER BY trading_date;

-- 7. Weekdays missing between the first and last loaded date (holidays are expected)
WITH calendar AS (
  SELECT explode(sequence(MIN(trading_date), MAX(trading_date), INTERVAL 1 DAY)) AS day
  FROM workspace.bronze.daily_prices
)
SELECT day, date_format(day, 'EEEE') AS weekday
FROM calendar
WHERE dayofweek(day) BETWEEN 2 AND 6
  AND day NOT IN (SELECT trading_date FROM workspace.bronze.daily_prices)
ORDER BY day;

-- 8. Tickers present on one date but not another (edit both dates)
SELECT COALESCE(a.ticker, b.ticker) AS ticker,
       CASE WHEN a.ticker IS NULL THEN 'only on second date' ELSE 'only on first date' END AS seen,
       COALESCE(a.volume, b.volume) AS volume
FROM (SELECT ticker, volume FROM workspace.bronze.daily_prices WHERE trading_date = '2026-12-21') a
FULL OUTER JOIN
     (SELECT ticker, volume FROM workspace.bronze.daily_prices WHERE trading_date = '2026-12-22') b
  ON a.ticker = b.ticker
WHERE a.ticker IS NULL OR b.ticker IS NULL
ORDER BY volume DESC;
