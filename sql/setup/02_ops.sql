-- One-time setup for pipeline operations. Safe to rerun.
CREATE SCHEMA IF NOT EXISTS workspace.ops
COMMENT 'Pipeline logs and monitoring';

CREATE TABLE IF NOT EXISTS workspace.ops.pipeline_log (
  run_id        STRING NOT NULL,
  task          STRING NOT NULL,
  trading_date  DATE,
  status        STRING NOT NULL,
  http_status   INT,
  rows_expected BIGINT,
  rows_loaded   BIGINT,
  rows_rejected BIGINT,
  warnings      STRING,
  error_message STRING,
  downloaded_at TIMESTAMP,
  started_at    TIMESTAMP,
  finished_at   TIMESTAMP
)
COMMENT 'Append-only, one row per task attempt';
