-- Stored rows for 25 well-known tickers. Read only.
-- To check another range, change the two dates.
SELECT *
FROM workspace.bronze.daily_prices
WHERE ticker IN (
    'AAPL', 'MSFT', 'NVDA', 'AMZN', 'GOOGL', 'META', 'TSLA', 'BRK.B', 'JPM', 'V',
    'MA', 'UNH', 'JNJ', 'XOM', 'WMT', 'COST', 'PG', 'HD', 'KO', 'DIS',
    'NFLX', 'AMD', 'BAC', 'TSM', 'RIVN'
  )
ORDER BY ticker, trading_date;
