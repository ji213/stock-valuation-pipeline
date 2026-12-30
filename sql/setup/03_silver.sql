-- One-time setup for the silver layer. Safe to rerun.
CREATE SCHEMA IF NOT EXISTS workspace.silver
COMMENT 'Cleaned, standardized and adjusted data';

-- One row per ticker per trading date. The job keeps that key unique; Delta does not.
-- Raw prices stay in bronze: raw price = adj price / split_factor,
-- raw volume = adj volume * split_factor.
CREATE TABLE IF NOT EXISTS workspace.silver.daily_prices (
  ticker             STRING    NOT NULL,
  trading_date       DATE      NOT NULL,
  adj_open           DOUBLE,
  adj_high           DOUBLE,
  adj_low            DOUBLE,
  adj_close          DOUBLE,
  adj_vwap           DOUBLE,
  adj_volume         DOUBLE,
  split_factor       DOUBLE    NOT NULL COMMENT '1.0 when no later split has taken effect',
  bronze_ingested_at TIMESTAMP NOT NULL COMMENT 'ingested_at of the bronze row this was built from'
)
COMMENT 'Split-adjusted daily prices';
