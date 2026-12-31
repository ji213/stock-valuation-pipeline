-- Daily health check of workspace.ops.pipeline_log for the last 24 hours.
-- Times are shown in New York time.

-- 1. One row per nightly task. Anything other than OK needs a look.
--    "skipped" is normal for the price tasks after a weekend or holiday.
WITH expected(task) AS (
  VALUES ('ingest_daily_prices'), ('load_daily_prices'), ('cleanup_landing'),
         ('ingest_stock_splits'), ('load_stock_splits')
),
recent AS (
  SELECT *
  FROM workspace.ops.pipeline_log
  WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
),
summary AS (
  SELECT
    task,
    COUNT(*) AS runs,
    COUNT_IF(status = 'failed') AS failed_runs,
    max_by(status, started_at) AS latest_status,
    max_by(warnings, started_at) AS latest_warnings,
    MAX(started_at) AS latest_start
  FROM recent
  GROUP BY task
)
SELECT
  e.task,
  CASE
    WHEN s.task IS NULL THEN 'MISSING'
    WHEN s.latest_status = 'failed' THEN 'FAILED'
    WHEN s.failed_runs > 0 THEN 'RECOVERED'
    WHEN s.latest_warnings IS NOT NULL THEN 'WARNING'
    ELSE 'OK'
  END AS health,
  s.latest_status,
  s.runs,
  s.failed_runs,
  from_utc_timestamp(s.latest_start, 'America/New_York') AS latest_start_ny,
  s.latest_warnings
FROM expected AS e
LEFT JOIN summary AS s ON s.task = e.task
ORDER BY e.task;

-- 2. Failures and warnings, including backfill runs. No rows is a pass.
SELECT
  from_utc_timestamp(started_at, 'America/New_York') AS started_ny,
  task, status, trading_date, http_status, rows_rejected, warnings, error_message, run_id
FROM workspace.ops.pipeline_log
WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
  AND (status = 'failed' OR warnings IS NOT NULL OR rows_rejected > 0)
ORDER BY started_at DESC;

-- 3. Every run, newest first.
SELECT
  from_utc_timestamp(started_at, 'America/New_York') AS started_ny,
  task, status, trading_date, rows_expected, rows_loaded, rows_rejected,
  timestampdiff(SECOND, started_at, finished_at) AS seconds,
  run_id
FROM workspace.ops.pipeline_log
WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
ORDER BY started_at DESC;
