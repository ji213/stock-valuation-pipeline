# Databricks notebook source
# Saves one trading day of prices to the landing volume, unchanged.
# Leave the trading_date box empty to load yesterday (New York time).
# Execution starts at main(), in the last cell.

import uuid
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from src.massive_prices import DownloadError, download_day
from src.pipeline_log import write_log

TASK = "ingest_daily_prices"

# COMMAND ----------

def resolve_trading_date(requested: str) -> date:
    if requested:
        return date.fromisoformat(requested)
    return datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=1)

# COMMAND ----------

def main() -> None:
    dbutils.widgets.text("trading_date", "", "Trading date (YYYY-MM-DD)")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")

    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    started_at = datetime.now(timezone.utc)
    trading_date = None

    try:
        trading_date = resolve_trading_date(dbutils.widgets.get("trading_date").strip())
        print(f"Trading date: {trading_date}")
        api_key = dbutils.secrets.get(scope="stocks", key="massive_api_key")
        result = download_day(trading_date, api_key)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            trading_date=trading_date,
            http_status=error.http_status if isinstance(error, DownloadError) else None,
            error_message=f"{type(error).__name__}: {error}",
        )
        raise  # the job must still fail so it can alert

    write_log(
        spark, run_id, TASK, started_at, result["status"],
        trading_date=trading_date,
        http_status=result["http_status"],
        rows_expected=result["rows"],
        downloaded_at=result["downloaded_at"],
    )

    if result["status"] == "skipped":
        dbutils.notebook.exit(f"No prices for {trading_date}. Nothing saved.")
    dbutils.notebook.exit(f"Saved {result['rows']} results for {trading_date}.")

# COMMAND ----------

main()
