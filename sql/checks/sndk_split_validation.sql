-- SNDK: raw split rows and the unadjusted prices around each 2026 split.

-- 1. Split rows as received. No rows means the feed has no split for SNDK.
SELECT *
FROM workspace.bronze.stock_splits
WHERE ticker = 'SNDK'
ORDER BY execution_date;

-- 2. Daily prices 30 calendar days either side of each split.
--    days_from_split = 0 should be the first day at the new price. A forward split
--    lowers the price and raises volume; a reverse split does the opposite.
SELECT
  s.execution_date,
  s.split_from,
  s.split_to,
  datediff(d.trading_date, s.execution_date) AS days_from_split,
  d.*
FROM workspace.bronze.stock_splits AS s
JOIN workspace.bronze.daily_prices AS d
  ON d.ticker = s.ticker
 AND d.trading_date BETWEEN date_sub(s.execution_date, 30)
                        AND date_add(s.execution_date, 30)
WHERE s.ticker = 'SNDK'
  AND s.execution_date >= DATE '2026-01-01'
ORDER BY s.execution_date, d.trading_date;

-- 3. Preview of silver: split-adjusted values only. Raw values are in query 2.
--    The factor covers every split after the price date that has already happened,
--    so days on or after the latest split have a factor of 1.
WITH as_of AS (
  SELECT MAX(trading_date) AS as_of_date
  FROM workspace.bronze.daily_prices
),
factors AS (
  SELECT
    p.ticker,
    p.trading_date,
    COALESCE(EXP(SUM(LN(s.split_from / s.split_to))), 1.0) AS split_factor
  FROM workspace.bronze.daily_prices AS p
  CROSS JOIN as_of AS a
  LEFT JOIN workspace.bronze.stock_splits AS s
    ON s.ticker = p.ticker
   AND s.execution_date >  p.trading_date
   AND s.execution_date <= a.as_of_date
  WHERE p.ticker = 'SNDK'
    AND p.trading_date BETWEEN DATE '2026-10-21' AND DATE '2026-12-20'
  GROUP BY p.ticker, p.trading_date
)
SELECT
  p.trading_date,
  f.split_factor,
  ROUND(p.open  * f.split_factor, 4) AS adj_open,
  ROUND(p.high  * f.split_factor, 4) AS adj_high,
  ROUND(p.low   * f.split_factor, 4) AS adj_low,
  ROUND(p.close * f.split_factor, 4) AS adj_close,
  ROUND(p.volume / f.split_factor)   AS adj_volume
FROM factors AS f
JOIN workspace.bronze.daily_prices AS p
  ON p.ticker = f.ticker
 AND p.trading_date = f.trading_date
ORDER BY p.trading_date;
