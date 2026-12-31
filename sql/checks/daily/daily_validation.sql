-- Daily validation of the pipeline and every existing layer. Read only.
-- Run each morning, after the nightly job has finished.
--
-- Query 1 is the summary: one row per check, problems first.
--   FAIL  data is missing or wrong, or a task did not run
--   WARN  worth a look, but may be normal
-- Queries 2 and 3 show the detail behind a problem.
--
-- To add a check, add a SELECT to "results" returning
-- (layer, check_name, severity, problems, details).

-- 1. Summary.
WITH today AS (
  SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/New_York')) AS d
),

-- Pipeline: what each nightly task did in the last 24 hours.
expected_tasks(task) AS (
  VALUES ('ingest_daily_prices'), ('load_daily_prices'), ('cleanup_landing'),
         ('ingest_stock_splits'), ('load_stock_splits'), ('build_silver_prices')
),
recent AS (
  SELECT *
  FROM workspace.ops.pipeline_log
  WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
),
task_runs AS (
  SELECT
    task,
    COUNT_IF(status = 'failed') AS failed_runs,
    max_by(status, started_at) AS latest_status,
    max_by(warnings, started_at) AS latest_warnings
  FROM recent
  GROUP BY task
),
task_health AS (
  SELECT e.task, t.task IS NULL AS did_not_run, t.failed_runs, t.latest_status, t.latest_warnings
  FROM expected_tasks AS e
  LEFT JOIN task_runs AS t ON t.task = e.task
),

-- Bronze prices: every weekday since the first loaded date, minus market holidays.
loaded AS (
  SELECT trading_date, COUNT(*) AS row_count, COUNT(DISTINCT ticker) AS tickers
  FROM workspace.bronze.daily_prices
  GROUP BY trading_date
),
closed AS (
  SELECT DISTINCT trading_date
  FROM workspace.ops.pipeline_log
  WHERE task IN ('ingest_daily_prices', 'ingest_daily_prices_backfill')
    AND status = 'skipped'
    AND http_status = 200
),
calendar AS (
  SELECT explode(sequence(first_date, date_sub(d, 1), INTERVAL 1 DAY)) AS day
  FROM (SELECT MIN(trading_date) AS first_date FROM loaded) CROSS JOIN today
),
missing_days AS (
  SELECT c.day
  FROM calendar AS c
  LEFT ANTI JOIN loaded AS l ON l.trading_date = c.day
  LEFT ANTI JOIN closed AS x ON x.trading_date = c.day
  WHERE dayofweek(c.day) BETWEEN 2 AND 6
),
low_days AS (
  SELECT trading_date
  FROM loaded
  WHERE row_count < 0.8 * (SELECT median(row_count) FROM loaded)
),
-- Rows in the file (from the latest successful load) against rows stored.
file_counts AS (
  SELECT trading_date, max_by(rows_expected, started_at) AS rows_expected
  FROM workspace.ops.pipeline_log
  WHERE task = 'load_daily_prices' AND status = 'success'
  GROUP BY trading_date
),
reject_counts AS (
  SELECT trading_date, COUNT(*) AS rejected_rows
  FROM workspace.bronze.daily_prices_rejects
  GROUP BY trading_date
),
count_mismatches AS (
  SELECT f.trading_date
  FROM file_counts AS f
  LEFT JOIN loaded AS l ON l.trading_date = f.trading_date
  LEFT JOIN reject_counts AS r ON r.trading_date = f.trading_date
  WHERE NOT ((COALESCE(l.row_count, 0) + COALESCE(r.rejected_rows, 0)) <=> f.rows_expected)
),

-- Silver: compared with bronze, and split factors recalculated.
joined AS (
  SELECT
    b.ticker AS b_ticker,
    s.ticker AS s_ticker,
    NOT (round(b.open   * s.split_factor, 2) <=> s.adj_open)
      OR NOT (round(b.high   * s.split_factor, 2) <=> s.adj_high)
      OR NOT (round(b.low    * s.split_factor, 2) <=> s.adj_low)
      OR NOT (round(b.close  * s.split_factor, 2) <=> s.adj_close)
      OR NOT (round(b.vwap   * s.split_factor, 2) <=> s.adj_vwap)
      OR NOT (round(b.volume / s.split_factor, 2) <=> s.adj_volume) AS wrong_value,
    b.ingested_at > s.bronze_ingested_at AS out_of_date
  FROM workspace.bronze.daily_prices AS b
  FULL OUTER JOIN workspace.silver.daily_prices AS s
    ON s.ticker = b.ticker AND s.trading_date = b.trading_date
),
silver_counts AS (
  SELECT
    COUNT_IF(s_ticker IS NULL) AS in_bronze_only,
    COUNT_IF(b_ticker IS NULL) AS in_silver_only,
    COUNT_IF(b_ticker IS NOT NULL AND s_ticker IS NOT NULL AND wrong_value) AS wrong_values,
    COUNT_IF(out_of_date) AS out_of_date
  FROM joined
),
splits AS (
  SELECT DISTINCT ticker, execution_date, split_from, split_to
  FROM workspace.bronze.stock_splits
  WHERE execution_date <= (SELECT MAX(trading_date) FROM loaded)
),
expected_factors AS (
  SELECT p.ticker, p.trading_date, exp(SUM(ln(s.split_from / s.split_to))) AS factor
  FROM workspace.silver.daily_prices AS p
  JOIN splits AS s ON s.ticker = p.ticker AND s.execution_date > p.trading_date
  GROUP BY p.ticker, p.trading_date
),
wrong_factors AS (
  SELECT p.ticker
  FROM workspace.silver.daily_prices AS p
  LEFT JOIN expected_factors AS e
    ON e.ticker = p.ticker AND e.trading_date = p.trading_date
  WHERE abs(p.split_factor - COALESCE(e.factor, 1.0)) > 1e-6 * COALESCE(e.factor, 1.0)
),

results (layer, check_name, severity, problems, details) AS (
  SELECT 'pipeline', 'task did not run in 24 hours', 'FAIL',
         COUNT_IF(did_not_run),
         array_join(collect_list(IF(did_not_run, task, NULL)), ', ')
  FROM task_health
  UNION ALL
  SELECT 'pipeline', 'latest run of a task failed', 'FAIL',
         COUNT_IF(latest_status = 'failed'),
         array_join(collect_list(IF(latest_status = 'failed', task, NULL)), ', ')
  FROM task_health
  UNION ALL
  SELECT 'pipeline', 'failed runs in 24 hours, any task', 'WARN',
         COUNT_IF(status = 'failed'),
         array_join(collect_set(IF(status = 'failed', task, NULL)), ', ')
  FROM recent
  UNION ALL
  SELECT 'pipeline', 'task finished with warnings', 'WARN',
         COUNT_IF(latest_warnings IS NOT NULL),
         array_join(collect_list(IF(latest_warnings IS NOT NULL,
                                    concat(task, ': ', latest_warnings), NULL)), ' | ')
  FROM task_health
  UNION ALL
  SELECT 'bronze', 'weekdays with no prices', 'FAIL',
         COUNT(*), array_join(slice(sort_array(collect_list(string(day)), false), 1, 10), ', ')
  FROM missing_days
  UNION ALL
  SELECT 'bronze', 'days with under 80% of typical rows', 'WARN',
         COUNT(*), array_join(slice(sort_array(collect_list(string(trading_date)), false), 1, 10), ', ')
  FROM low_days
  UNION ALL
  SELECT 'bronze', 'dates where stored rows do not match the file', 'FAIL',
         COUNT(*), array_join(slice(sort_array(collect_list(string(trading_date)), false), 1, 10), ', ')
  FROM count_mismatches
  UNION ALL
  SELECT 'bronze', 'duplicate price rows', 'FAIL',
         COALESCE(SUM(row_count - tickers), 0), ''
  FROM loaded
  UNION ALL
  SELECT 'bronze', 'rejected price rows on the latest date', 'WARN',
         COUNT(*), ''
  FROM workspace.bronze.daily_prices_rejects
  WHERE trading_date = (SELECT MAX(trading_date) FROM loaded)
  UNION ALL
  SELECT 'bronze', 'splits table is empty', 'FAIL',
         IF(COUNT(*) = 0, 1, 0), ''
  FROM workspace.bronze.stock_splits
  UNION ALL
  SELECT 'bronze', 'duplicate split ids', 'FAIL', COUNT(*), ''
  FROM (
    SELECT split_id, source
    FROM workspace.bronze.stock_splits
    GROUP BY split_id, source
    HAVING COUNT(*) > 1
  )
  UNION ALL
  SELECT 'silver', 'rows in bronze but not silver', 'FAIL', in_bronze_only, '' FROM silver_counts
  UNION ALL
  SELECT 'silver', 'rows in silver but not bronze', 'FAIL', in_silver_only, '' FROM silver_counts
  UNION ALL
  SELECT 'silver', 'values that do not match bronze x factor', 'FAIL', wrong_values, '' FROM silver_counts
  UNION ALL
  SELECT 'silver', 'rows older than their bronze row', 'FAIL', out_of_date, '' FROM silver_counts
  UNION ALL
  SELECT 'silver', 'duplicate ticker and date', 'FAIL', COUNT(*), ''
  FROM (
    SELECT ticker, trading_date
    FROM workspace.silver.daily_prices
    GROUP BY ticker, trading_date
    HAVING COUNT(*) > 1
  )
  UNION ALL
  SELECT 'silver', 'wrong split factor', 'FAIL', COUNT(*),
         array_join(slice(sort_array(collect_set(ticker)), 1, 10), ', ')
  FROM wrong_factors
)
SELECT
  IF(problems = 0, 'PASS', severity) AS result,
  layer,
  check_name,
  problems,
  IF(problems = 0, '', details) AS details
FROM results
ORDER BY CASE result WHEN 'FAIL' THEN 1 WHEN 'WARN' THEN 2 ELSE 3 END, layer, check_name;

-- 2. Failed runs, warnings and rejects in the last 24 hours. No rows is a pass.
SELECT
  from_utc_timestamp(started_at, 'America/New_York') AS started_ny,
  task, status, trading_date, http_status, rows_rejected, warnings, error_message, run_id
FROM workspace.ops.pipeline_log
WHERE started_at >= current_timestamp() - INTERVAL 24 HOURS
  AND (status = 'failed' OR warnings IS NOT NULL OR rows_rejected > 0)
ORDER BY started_at DESC;

-- 3. The last 5 trading dates in each price layer. The counts should match.
SELECT
  trading_date,
  COUNT_IF(layer = 'bronze') AS bronze_rows,
  COUNT_IF(layer = 'silver') AS silver_rows
FROM (
  SELECT trading_date, 'bronze' AS layer FROM workspace.bronze.daily_prices
  UNION ALL
  SELECT trading_date, 'silver' FROM workspace.silver.daily_prices
)
GROUP BY trading_date
ORDER BY trading_date DESC
LIMIT 5;
