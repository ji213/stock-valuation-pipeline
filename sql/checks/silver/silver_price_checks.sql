-- Validates silver.daily_prices against bronze. Read only.
-- Run after a silver build. If bronze has loaded since, newer dates show as missing.

-- 1. Summary. Every row should say PASS.
WITH joined AS (
  SELECT
    b.ticker AS b_ticker,
    s.ticker AS s_ticker,
    -- true when a bronze value and its silver value are not what we expect
    NOT (round(b.open   * s.split_factor, 2) <=> s.adj_open)   AS bad_open,
    NOT (round(b.high   * s.split_factor, 2) <=> s.adj_high)   AS bad_high,
    NOT (round(b.low    * s.split_factor, 2) <=> s.adj_low)    AS bad_low,
    NOT (round(b.close  * s.split_factor, 2) <=> s.adj_close)  AS bad_close,
    NOT (round(b.vwap   * s.split_factor, 2) <=> s.adj_vwap)   AS bad_vwap,
    NOT (round(b.volume / s.split_factor, 2) <=> s.adj_volume) AS bad_volume,
    b.ingested_at > s.bronze_ingested_at AS out_of_date
  FROM workspace.bronze.daily_prices AS b
  FULL OUTER JOIN workspace.silver.daily_prices AS s
    ON s.ticker = b.ticker AND s.trading_date = b.trading_date
),
counts AS (
  SELECT
    COUNT_IF(s_ticker IS NULL) AS in_bronze_only,
    COUNT_IF(b_ticker IS NULL) AS in_silver_only,
    COUNT_IF(b_ticker IS NOT NULL AND s_ticker IS NOT NULL
             AND (bad_open OR bad_high OR bad_low OR bad_close OR bad_vwap OR bad_volume))
      AS wrong_values,
    COUNT_IF(out_of_date) AS out_of_date
  FROM joined
),
duplicates AS (
  SELECT COUNT(*) AS duplicate_keys
  FROM (
    SELECT ticker, trading_date
    FROM workspace.silver.daily_prices
    GROUP BY ticker, trading_date
    HAVING COUNT(*) > 1
  )
),
results AS (
  SELECT stack(5,
    'rows in bronze but not silver', in_bronze_only,
    'rows in silver but not bronze', in_silver_only,
    'values that do not match bronze x factor', wrong_values,
    'rows older than their bronze row', out_of_date,
    'duplicate ticker and date', duplicate_keys
  ) AS (check_name, problems)
  FROM counts CROSS JOIN duplicates
)
SELECT check_name, problems, IF(problems = 0, 'PASS', 'FAIL') AS result
FROM results;

-- 2. Totals side by side. The two rows should be identical.
SELECT 'bronze' AS layer, COUNT(*) AS rows, COUNT(DISTINCT trading_date) AS dates,
       COUNT(DISTINCT ticker) AS tickers, MIN(trading_date) AS first_date,
       MAX(trading_date) AS last_date
FROM workspace.bronze.daily_prices
UNION ALL
SELECT 'silver', COUNT(*), COUNT(DISTINCT trading_date), COUNT(DISTINCT ticker),
       MIN(trading_date), MAX(trading_date)
FROM workspace.silver.daily_prices;

-- 3. Split factors, recalculated here from the splits table. No rows is a pass.
--    Query 1 trusts split_factor, so this checks the factor itself.
WITH as_of AS (
  SELECT MAX(trading_date) AS d FROM workspace.bronze.daily_prices
),
splits AS (
  SELECT DISTINCT ticker, execution_date, split_from, split_to
  FROM workspace.bronze.stock_splits CROSS JOIN as_of
  WHERE execution_date <= as_of.d
),
expected AS (
  SELECT p.ticker, p.trading_date,
         exp(SUM(ln(s.split_from / s.split_to))) AS factor
  FROM workspace.silver.daily_prices AS p
  JOIN splits AS s ON s.ticker = p.ticker AND s.execution_date > p.trading_date
  GROUP BY p.ticker, p.trading_date
)
SELECT p.ticker, p.trading_date, p.split_factor, COALESCE(e.factor, 1.0) AS expected_factor
FROM workspace.silver.daily_prices AS p
LEFT JOIN expected AS e ON e.ticker = p.ticker AND e.trading_date = p.trading_date
WHERE abs(p.split_factor - COALESCE(e.factor, 1.0)) > 1e-6 * COALESCE(e.factor, 1.0)
ORDER BY p.ticker, p.trading_date
LIMIT 100;

-- 4. For information: precision lost to 2-decimal rounding, and how much was adjusted.
SELECT
  COUNT_IF(split_factor <> 1) AS adjusted_rows,
  COUNT(DISTINCT CASE WHEN split_factor <> 1 THEN ticker END) AS adjusted_tickers,
  COUNT_IF(adj_close = 0) AS close_rounded_to_zero,
  COUNT(DISTINCT CASE WHEN adj_close = 0 THEN ticker END) AS tickers_with_zero_close
FROM workspace.silver.daily_prices;
