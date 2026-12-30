-- Splits of heavily traded tickers since 2026-01-01, checked against our prices.
-- "Popular" means the top 500 by median daily dollar volume. Splits do not change
-- dollar volume, so unadjusted prices are fine for this. ETFs can appear too.
-- Across a split, close on the date / close before should be near split_from / split_to.
-- It will not be exact, because the stock also moves that day.
WITH popular AS (
  SELECT ticker, median(close * volume) AS median_dollar_volume
  FROM workspace.bronze.daily_prices
  WHERE trading_date >= DATE '2026-01-01'
  GROUP BY ticker
  ORDER BY median_dollar_volume DESC
  LIMIT 500
),
splits AS (
  SELECT s.split_id, s.ticker, s.execution_date, s.adjustment_type,
         s.split_from, s.split_to, p.median_dollar_volume
  FROM workspace.bronze.stock_splits AS s
  JOIN popular AS p ON p.ticker = s.ticker
  WHERE s.execution_date BETWEEN DATE '2026-01-01' AND current_date()
),
around AS (
  -- Last price before the split, and first price on or after it, within 10 days
  SELECT s.split_id,
    max_by(d.trading_date, d.trading_date) FILTER (WHERE d.trading_date < s.execution_date) AS date_before,
    max_by(d.close, d.trading_date) FILTER (WHERE d.trading_date < s.execution_date) AS close_before,
    min_by(d.trading_date, d.trading_date) FILTER (WHERE d.trading_date >= s.execution_date) AS date_on,
    min_by(d.close, d.trading_date) FILTER (WHERE d.trading_date >= s.execution_date) AS close_on
  FROM splits AS s
  JOIN workspace.bronze.daily_prices AS d
    ON d.ticker = s.ticker
   AND d.trading_date BETWEEN date_sub(s.execution_date, 10) AND date_add(s.execution_date, 10)
  GROUP BY s.split_id
)
SELECT
  s.ticker,
  s.execution_date,
  s.adjustment_type,
  s.split_from,
  s.split_to,
  a.date_before,
  a.close_before,
  a.date_on,
  a.close_on,
  round(s.split_from / s.split_to, 4) AS expected_price_ratio,
  round(a.close_on / a.close_before, 4) AS actual_price_ratio,
  CASE
    WHEN a.close_before IS NULL OR a.close_on IS NULL THEN 'no price on one side'
    -- A tiny ratio change, such as a small stock dividend, is hidden by normal price moves
    WHEN abs(s.split_from / s.split_to - 1) < 0.2 THEN 'too small to tell'
    WHEN abs((a.close_on / a.close_before) / (s.split_from / s.split_to) - 1) <= 0.2 THEN 'matches'
    ELSE 'CHECK'
  END AS result,
  round(s.median_dollar_volume) AS median_dollar_volume
FROM splits AS s
LEFT JOIN around AS a ON a.split_id = s.split_id
ORDER BY s.ticker, s.execution_date;
