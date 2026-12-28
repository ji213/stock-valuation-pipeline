"""Append one row to the pipeline log."""

from datetime import date, datetime, timezone

LOG_TABLE = "workspace.ops.pipeline_log"

LOG_SCHEMA = """
    run_id STRING, task STRING, trading_date DATE, status STRING, http_status INT,
    rows_expected BIGINT, rows_loaded BIGINT, rows_rejected BIGINT, warnings STRING,
    error_message STRING, downloaded_at TIMESTAMP, started_at TIMESTAMP, finished_at TIMESTAMP
"""


def write_log(
    spark,
    run_id: str,
    task: str,
    started_at: datetime,
    status: str,
    trading_date: date | None = None,
    http_status: int | None = None,
    rows_expected: int | None = None,
    rows_loaded: int | None = None,
    rows_rejected: int | None = None,
    warnings: str | None = None,
    error_message: str | None = None,
    downloaded_at: datetime | None = None,
) -> None:
    row = (
        run_id,
        task,
        trading_date,
        status,
        http_status,
        rows_expected,
        rows_loaded,
        rows_rejected,
        warnings,
        error_message[:2000] if error_message else None,
        downloaded_at,
        started_at,
        datetime.now(timezone.utc),
    )
    spark.createDataFrame([row], LOG_SCHEMA).write.mode("append").saveAsTable(LOG_TABLE)
