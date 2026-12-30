-- Checks on bronze.stock_splits for the last two years, including announced splits.
-- 731 days matches the nightly ingest window.

-- 1. Totals. rows and ids must match.
SELECT
  COUNT(*) AS rows,
  COUNT(DISTINCT split_id) AS ids,
  MIN(execution_date) AS first_date,
  MAX(execution_date) AS last_date,
  COUNT_IF(execution_date > current_date()) AS announced,
  MIN(downloaded_at) AS oldest_download,
  MAX(downloaded_at) AS newest_download
FROM workspace.bronze.stock_splits
WHERE execution_date >= date_sub(current_date(), 731);

-- 2. Bad values. Every count should be 0.
SELECT
  COUNT_IF(trim(ticker) = '') AS blank_ticker,
  COUNT_IF(split_from <= 0 OR split_to <= 0) AS ratio_zero_or_less,
  COUNT_IF(split_from = split_to) AS ratio_of_one,
  COUNT_IF(historical_adjustment_factor IS NULL
           AND execution_date <= current_date()) AS past_split_without_factor
FROM workspace.bronze.stock_splits
WHERE execution_date >= date_sub(current_date(), 731);

-- 3. Ratio direction by type. Look into any row under "other_way".
--    Expected: forward splits and stock dividends add shares, reverse splits remove them.
SELECT
  adjustment_type,
  COUNT(*) AS rows,
  COUNT_IF(split_to > split_from) AS more_shares,
  COUNT_IF(split_to < split_from) AS fewer_shares,
  COUNT_IF(CASE WHEN adjustment_type = 'reverse_split'
                THEN split_to >= split_from
                ELSE split_to <= split_from END) AS other_way
FROM workspace.bronze.stock_splits
WHERE execution_date >= date_sub(current_date(), 731)
GROUP BY adjustment_type;

-- 4. The source's cumulative factor should equal this split's ratio times the
--    next split's factor. Tickers with two splits on one date are left out.
--    No rows is a pass.
WITH same_day_tickers AS (
  SELECT DISTINCT ticker
  FROM workspace.bronze.stock_splits
  GROUP BY ticker, execution_date
  HAVING COUNT(*) > 1
),
chained AS (
  SELECT *,
    COALESCE(
      LEAD(historical_adjustment_factor) OVER (PARTITION BY ticker ORDER BY execution_date),
      1.0
    ) * split_from / split_to AS expected_factor
  FROM workspace.bronze.stock_splits
  WHERE historical_adjustment_factor IS NOT NULL
)
SELECT ticker, execution_date, adjustment_type, split_from, split_to,
       historical_adjustment_factor, expected_factor
FROM chained
LEFT ANTI JOIN same_day_tickers USING (ticker)
WHERE execution_date >= date_sub(current_date(), 731)
  AND abs(historical_adjustment_factor - expected_factor)
      > greatest(0.001 * greatest(historical_adjustment_factor, expected_factor), 0.000002)
ORDER BY ticker, execution_date;

-- 5. Same ticker and date more than once. Not an error in bronze; silver must decide.
SELECT ticker, execution_date, COUNT(*) AS rows,
       collect_list(concat(split_from, ':', split_to, ' ', adjustment_type)) AS entries
FROM workspace.bronze.stock_splits
WHERE execution_date >= date_sub(current_date(), 731)
GROUP BY ticker, execution_date
HAVING COUNT(*) > 1
ORDER BY execution_date DESC, ticker;

-- 6. Rejected records. No rows is a pass.
SELECT downloaded_at, reason, COUNT(*) AS rows
FROM workspace.bronze.stock_splits_rejects
GROUP BY downloaded_at, reason
ORDER BY downloaded_at DESC;

-- 7. Recent runs.
SELECT task, status, rows_expected, rows_loaded, rows_rejected, warnings,
       error_message, started_at
FROM workspace.ops.pipeline_log
WHERE task IN ('ingest_stock_splits', 'load_stock_splits')
ORDER BY started_at DESC
LIMIT 10;
