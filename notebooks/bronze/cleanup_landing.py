# Databricks notebook source
# Deletes landing files older than one year, but only for dates whose rows are
# verified in the bronze tables. dry_run is "true" unless set to "false", so a
# manual run only lists what would be deleted. Execution starts at main().

import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import functions as F

from src.date_ranges import today_new_york
from src.massive_prices import LANDING_ROOT, SOURCE, landing_folder
from src.pipeline_log import write_log

TASK = "cleanup_landing"
PRICES_TABLE = "workspace.bronze.daily_prices"
REJECTS_TABLE = "workspace.bronze.daily_prices_rejects"
KEEP_DAYS = 365

# COMMAND ----------

# Dates in landing that are older than the cutoff.
def old_dates(cutoff: date) -> list[date]:
    root = f"{LANDING_ROOT}/source={SOURCE}"
    if not os.path.isdir(root):
        return []
    dates = [
        date.fromisoformat(name.removeprefix("trading_date="))
        for name in os.listdir(root)
        if name.startswith("trading_date=")
    ]
    return sorted(day for day in dates if day < cutoff)


# Metadata of the newest complete download, or None if there is none.
def newest_metadata(folder: str) -> dict | None:
    names = set(os.listdir(folder))
    stamps = [
        name.removesuffix(".meta.json")
        for name in names
        if name.endswith(".meta.json")
    ]
    complete = [stamp for stamp in stamps if f"{stamp}.json" in names]
    if not complete:
        return None
    with open(f"{folder}/{max(complete)}.meta.json") as f:
        return json.load(f)

# COMMAND ----------

# Safe to delete only if the tables hold every record of the newest download.
def is_verified(trading_date: date, meta: dict) -> bool:
    downloaded_at = datetime.fromisoformat(meta["downloaded_at"])

    def rows_from_this_download(table: str) -> int:
        return (
            spark.table(table)
            .filter(F.col("trading_date") == F.lit(trading_date))
            .filter(F.col("downloaded_at") == F.lit(downloaded_at))
            .count()
        )

    total = rows_from_this_download(PRICES_TABLE) + rows_from_this_download(REJECTS_TABLE)
    return total == meta["result_count"]

# COMMAND ----------

def clean(cutoff: date, dry_run: bool) -> tuple[int, list[date]]:
    deleted = 0
    kept: list[date] = []

    for trading_date in old_dates(cutoff):
        folder = landing_folder(trading_date)
        names = os.listdir(folder)
        if not names:
            continue

        meta = newest_metadata(folder)
        if meta is None or not is_verified(trading_date, meta):
            print(f"{trading_date}: NOT verified, keeping {len(names)} files")
            kept.append(trading_date)
            continue

        for name in sorted(names):
            if not name.endswith(".json"):
                continue
            if dry_run:
                print(f"would delete {folder}/{name}")
            else:
                os.remove(f"{folder}/{name}")
            deleted += 1

    return deleted, kept

# COMMAND ----------

def main() -> None:
    dbutils.widgets.text("dry_run", "true", "Dry run (true/false)")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")

    dry_run = dbutils.widgets.get("dry_run").strip().lower() != "false"
    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    started_at = datetime.now(timezone.utc)
    cutoff = today_new_york() - timedelta(days=KEEP_DAYS)

    try:
        deleted, kept = clean(cutoff, dry_run)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            error_message=f"{type(error).__name__}: {error}",
        )
        raise

    verb = "Would delete" if dry_run else "Deleted"
    message = f"{verb} {deleted} files older than {cutoff}. Kept {len(kept)} unverified dates."
    warnings = f"unverified: {', '.join(map(str, kept))}" if kept else None
    write_log(spark, run_id, TASK, started_at, "success", warnings=warnings)
    dbutils.notebook.exit(message)

# COMMAND ----------

main()
