-- Checks the newest trading date in bronze. Read only; run all.

-- 1. Summary of the latest day. status should be PASS.
--    expected_date is the last weekday before today (New York). After a market
--    holiday it will show BEHIND although nothing is wrong.
WITH today AS (
  SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/New_York')) AS d
),
expected AS (
  SELECT date_sub(d, CASE dayofweek(d) WHEN 1 THEN 2 WHEN 2 THEN 3 ELSE 1 END) AS expected_date
  FROM today
),
by_day AS (
  SELECT trading_date, COUNT(*) AS row_count, COUNT(DISTINCT ticker) AS tickers,
    COUNT_IF(open <= 0 OR high <= 0 OR low <= 0 OR close <= 0) AS price_zero_or_less,
    COUNT_IF(high < low) AS high_below_low,
    COUNT_IF(open > high OR open < low OR close > high OR close < low) AS outside_high_low
  FROM workspace.bronze.daily_prices
  GROUP BY trading_date
),
latest AS (
  SELECT *, LAG(row_count) OVER (ORDER BY trading_date) AS previous_rows
  FROM by_day
  QUALIFY ROW_NUMBER() OVER (ORDER BY trading_date DESC) = 1
),
rejects AS (
  SELECT COUNT(*) AS rejected_rows
  FROM workspace.bronze.daily_prices_rejects
  WHERE trading_date = (SELECT trading_date FROM latest)
),
file_count AS (
  SELECT rows_expected
  FROM workspace.ops.pipeline_log
  WHERE task = 'load_daily_prices' AND status = 'success'
    AND trading_date = (SELECT trading_date FROM latest)
  ORDER BY started_at DESC
  LIMIT 1
)
SELECT
  CASE
    WHEN l.trading_date < e.expected_date THEN 'BEHIND'
    WHEN l.row_count <> l.tickers THEN 'DUPLICATES'
    WHEN NOT ((l.row_count + r.rejected_rows) <=> f.rows_expected) THEN 'COUNT MISMATCH'
    WHEN l.row_count < 0.9 * l.previous_rows THEN 'FEWER ROWS'
    ELSE 'PASS'
  END AS status,
  e.expected_date,
  l.trading_date AS latest_date,
  l.row_count,
  l.previous_rows,
  r.rejected_rows,
  f.rows_expected AS rows_in_file,
  l.price_zero_or_less,
  l.high_below_low,
  l.outside_high_low
FROM latest AS l
CROSS JOIN expected AS e
CROSS JOIN rejects AS r
LEFT JOIN file_count AS f ON TRUE;

-- 2. Rejected price records for the latest day. No rows is a pass.
SELECT reason, raw_record
FROM workspace.bronze.daily_prices_rejects
WHERE trading_date = (SELECT MAX(trading_date) FROM workspace.bronze.daily_prices);

-- 3. Splits that took effect on the latest day, with the price on both sides.
--    actual_ratio should be roughly expected_ratio for large splits.
WITH days AS (
  SELECT trading_date
  FROM workspace.bronze.daily_prices
  GROUP BY trading_date
  ORDER BY trading_date DESC
  LIMIT 2
),
bounds AS (
  SELECT MAX(trading_date) AS latest, MIN(trading_date) AS previous FROM days
)
SELECT s.ticker, s.execution_date, s.adjustment_type, s.split_from, s.split_to,
  before.close AS close_before, after.close AS close_on,
  ROUND(s.split_from / s.split_to, 4) AS expected_ratio,
  ROUND(after.close / before.close, 4) AS actual_ratio
FROM workspace.bronze.stock_splits AS s
CROSS JOIN bounds AS b
LEFT JOIN workspace.bronze.daily_prices AS before
  ON before.ticker = s.ticker AND before.trading_date = b.previous
LEFT JOIN workspace.bronze.daily_prices AS after
  ON after.ticker = s.ticker AND after.trading_date = b.latest
WHERE s.execution_date > b.previous AND s.execution_date <= b.latest
ORDER BY after.close * after.volume DESC NULLS LAST;

-- 4. Freshness of the splits table. hours_old should be under about 24.
SELECT
  from_utc_timestamp(MAX(downloaded_at), 'America/New_York') AS newest_download_ny,
  timestampdiff(HOUR, MAX(downloaded_at), current_timestamp()) AS hours_old
FROM workspace.bronze.stock_splits;
