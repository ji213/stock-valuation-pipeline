# Databricks notebook source
# Downloads every weekday in a date range into the landing volume.
# Dates already in the bronze table or in landing are skipped, so a stopped run
# can simply be started again. Execution starts at main(), in the last cell.

import uuid
from datetime import date, datetime, timezone

from pyspark.sql import functions as F

from src.date_ranges import read_date_range, weekdays_between
from src.massive_prices import DownloadError, download_day, has_complete_download
from src.pipeline_log import write_log

TASK = "ingest_daily_prices_backfill"
PRICES_TABLE = "workspace.bronze.daily_prices"
MAX_FAILURES_IN_A_ROW = 3

# COMMAND ----------

def loaded_dates(start: date, end: date) -> set[date]:
    rows = (
        spark.table(PRICES_TABLE)
        .filter(F.col("trading_date").between(start, end))
        .select("trading_date")
        .distinct()
        .collect()
    )
    return {row["trading_date"] for row in rows}

# COMMAND ----------

# Download each date and log it. One bad date does not stop the rest,
# but a bad key or several failures in a row do.
def download_dates(dates: list[date], api_key: str, run_id: str) -> tuple[dict, list[date]]:
    counts = {"success": 0, "skipped": 0}
    failed: list[date] = []
    failures_in_a_row = 0

    for number, trading_date in enumerate(dates, start=1):
        started_at = datetime.now(timezone.utc)
        try:
            result = download_day(trading_date, api_key)
        except Exception as error:
            http_status = error.http_status if isinstance(error, DownloadError) else None
            message = f"{type(error).__name__}: {error}"
            write_log(
                spark, run_id, TASK, started_at, "failed",
                trading_date=trading_date, http_status=http_status, error_message=message,
            )
            print(f"[{number}/{len(dates)}] {trading_date}: FAILED {message}")
            failed.append(trading_date)
            failures_in_a_row += 1

            if http_status == 401:
                raise RuntimeError("API key rejected. Stopping.") from error
            if failures_in_a_row >= MAX_FAILURES_IN_A_ROW:
                raise RuntimeError(
                    f"{failures_in_a_row} failures in a row, last: {message}. Stopping."
                ) from error
            continue

        failures_in_a_row = 0
        counts[result["status"]] += 1
        write_log(
            spark, run_id, TASK, started_at, result["status"],
            trading_date=trading_date,
            http_status=result["http_status"],
            rows_expected=result["rows"],
            downloaded_at=result["downloaded_at"],
        )
        print(f"[{number}/{len(dates)}] {trading_date}: {result['status']}, {result['rows']} rows")

    return counts, failed

# COMMAND ----------

def main() -> None:
    dbutils.widgets.text("start_date", "", "Start date (YYYY-MM-DD)")
    dbutils.widgets.text("end_date", "", "End date (YYYY-MM-DD)")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")

    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    start, end = read_date_range(
        dbutils.widgets.get("start_date").strip(),
        dbutils.widgets.get("end_date").strip(),
    )

    weekdays = weekdays_between(start, end)
    in_table = loaded_dates(start, end)
    needed = [
        day for day in weekdays
        if day not in in_table and not has_complete_download(day)
    ]
    print(f"{len(weekdays)} weekdays, {len(weekdays) - len(needed)} already downloaded, {len(needed)} to get")

    api_key = dbutils.secrets.get(scope="stocks", key="massive_api_key")
    counts, failed = download_dates(needed, api_key, run_id)

    summary = f"Downloaded {counts['success']}, no prices {counts['skipped']}, failed {len(failed)}."
    if failed:
        # Fail the run so it shows red; running again retries only what is missing
        raise RuntimeError(f"{summary} Failed dates: {', '.join(map(str, failed))}")
    dbutils.notebook.exit(summary)

# COMMAND ----------

main()
