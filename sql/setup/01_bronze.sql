-- One-time setup for the bronze layer. Safe to rerun.
CREATE SCHEMA IF NOT EXISTS workspace.bronze
COMMENT 'Data as received from the source';

CREATE VOLUME IF NOT EXISTS workspace.bronze.landing
COMMENT 'Original API downloads, unchanged';

CREATE TABLE IF NOT EXISTS workspace.bronze.daily_prices (
  ticker        STRING NOT NULL,
  trading_date  DATE   NOT NULL,
  open          DOUBLE,
  high          DOUBLE,
  low           DOUBLE,
  close         DOUBLE,
  volume        DOUBLE,
  vwap          DOUBLE,
  trade_count   BIGINT,
  source        STRING,
  downloaded_at TIMESTAMP,
  ingested_at   TIMESTAMP
)
COMMENT 'Unadjusted daily prices, one row per ticker per trading date';

CREATE TABLE IF NOT EXISTS workspace.bronze.daily_prices_rejects (
  trading_date  DATE NOT NULL,
  raw_record    STRING,
  reason        STRING,
  source        STRING,
  downloaded_at TIMESTAMP,
  ingested_at   TIMESTAMP
)
COMMENT 'Price records that failed validation, replaced one trading date at a time';
