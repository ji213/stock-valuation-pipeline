# Databricks notebook source
# Saves stock splits to the landing volume, unchanged.
# Set full_load to true for the first run. Otherwise it downloads splits from
# about 2 years ago onward, including announced ones.
# Execution starts at main(), in the last cell.

import uuid
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from src.massive_api import DownloadError
from src.massive_splits import download_splits
from src.pipeline_log import write_log

TASK = "ingest_stock_splits"
WINDOW_DAYS = 731  # about 2 years

# COMMAND ----------

def resolve_window_start(full_load: bool) -> date | None:
    if full_load:
        return None
    return datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=WINDOW_DAYS)

# COMMAND ----------

def main() -> None:
    dbutils.widgets.dropdown("full_load", "false", ["false", "true"], "Full load")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")

    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    started_at = datetime.now(timezone.utc)

    try:
        window_start = resolve_window_start(dbutils.widgets.get("full_load") == "true")
        print(f"Splits from: {window_start or 'the beginning'}")
        api_key = dbutils.secrets.get(scope="stocks", key="massive_api_key")
        result = download_splits(api_key, window_start)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            http_status=error.http_status if isinstance(error, DownloadError) else None,
            error_message=f"{type(error).__name__}: {error}",
        )
        raise  # the job must still fail so it can alert

    write_log(
        spark, run_id, TASK, started_at, "success",
        http_status=result["http_status"],
        rows_expected=result["rows"],
        downloaded_at=result["downloaded_at"],
    )
    dbutils.notebook.exit(f"Saved {result['rows']} splits in {result['pages']} pages.")

# COMMAND ----------

main()
