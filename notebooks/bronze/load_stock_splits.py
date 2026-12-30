# Databricks notebook source
# Loads the newest stock splits download from the landing volume into bronze.
# The table is updated to match the download: new splits are inserted, existing
# ones updated, and splits the source dropped from the window are deleted.
# Rejected records are kept in a history table.
# Run sql/setup/01_bronze.sql and 02_ops.sql once before the first run.
# Execution starts at main(), called in the last cell.

import glob
import json
import os
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.pipeline_log import write_log

SOURCE = "massive"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/stock_splits"
SPLITS_TABLE = "workspace.bronze.stock_splits"
REJECTS_TABLE = "workspace.bronze.stock_splits_rejects"
TASK = "load_stock_splits"
MAX_REJECT_SHARE = 0.01  # fail the load above 1% rejected

# (column, API field, type)
FIELDS: list[tuple[str, str, str]] = [
    ("split_id", "id", "string"),
    ("ticker", "ticker", "string"),
    ("execution_date", "execution_date", "date"),
    ("split_from", "split_from", "double"),
    ("split_to", "split_to", "double"),
    ("adjustment_type", "adjustment_type", "string"),
    ("historical_adjustment_factor", "historical_adjustment_factor", "double"),
]
COLUMNS = [column for column, _, _ in FIELDS]

# COMMAND ----------

# 1. Find the newest complete download. Returns None if there is none.
# A .meta.json is written last, so its presence means every page was saved.
def find_latest_meta() -> str | None:
    paths = glob.glob(f"{LANDING_ROOT}/source={SOURCE}/download_date=*/*.meta.json")
    if not paths:
        return None
    return max(paths, key=os.path.basename)  # timestamp names sort correctly as text

# COMMAND ----------

# 2. Read every page and check the download as a whole. Any problem stops the load.
def read_download(meta_path: str) -> tuple[list[dict], dict]:
    with open(meta_path) as f:
        meta = json.load(f)

    records: list[dict] = []
    for name in meta["files"]:
        with open(os.path.join(os.path.dirname(meta_path), name), "rb") as f:
            body = json.load(f)
        if body.get("status") != "OK":
            raise ValueError(f"{name}: unexpected status {body.get('status')}")
        records.extend(body.get("results") or [])

    if not records:
        raise ValueError("Download has no results")
    if len(records) != meta.get("result_count"):
        raise ValueError(
            f"Row counts disagree: files {len(records)}, metadata {meta.get('result_count')}"
        )
    return records, meta

# COMMAND ----------

# 3a. Turn each record into columns, keeping the record as text for rejects.
# Each field gets <name>_text (as sent) and <name> (typed, null if unreadable).
def parse_records(records: list[dict]) -> DataFrame:
    rows = [(json.dumps(record),) for record in records]
    parsed = spark.createDataFrame(rows, "raw_record STRING")

    for column, field, data_type in FIELDS:
        text_column = f"{column}_text"
        parsed = parsed.withColumn(text_column, F.get_json_object("raw_record", f"$.{field}"))
        parsed = parsed.withColumn(column, F.expr(f"try_cast({text_column} AS {data_type})"))

    return parsed


# 3b. Each rule gives its message when the row breaks it, and null when it is fine.
def build_rules() -> list[Column]:
    split_id = F.col("split_id")
    rows_with_same_id = F.count("*").over(Window.partitionBy("split_id"))
    factor = F.col("historical_adjustment_factor")

    def is_blank(name: str) -> Column:
        return F.col(name).isNull() | (F.trim(F.col(name)) == "")

    def not_positive(name: str) -> Column:
        return F.col(name).isNull() | (F.col(name) <= 0)

    return [
        F.when(is_blank("split_id"), F.lit("missing id")),
        F.when(split_id.isNotNull() & (rows_with_same_id > 1), F.lit("repeated id")),
        F.when(is_blank("ticker"), F.lit("missing ticker")),
        F.when(F.col("execution_date").isNull(), F.lit("bad or missing execution_date")),
        F.when(not_positive("split_from"), F.lit("bad or missing split_from")),
        F.when(not_positive("split_to"), F.lit("bad or missing split_to")),
        # Announced splits have no factor yet, so only an unreadable one is bad
        F.when(
            factor.isNull() & F.col("historical_adjustment_factor_text").isNotNull(),
            F.lit("unreadable historical_adjustment_factor"),
        ),
    ]


# 3c. Label each row with what is wrong with it, then separate good from bad.
def split_records(records: list[dict]) -> tuple[DataFrame, DataFrame]:
    checked = parse_records(records).withColumn("reason", F.concat_ws("; ", *build_rules()))
    good = checked.filter(F.col("reason") == "").select(*COLUMNS)
    rejected = checked.filter(F.col("reason") != "")
    return good, rejected

# COMMAND ----------

def audit_columns(downloaded_at: datetime) -> list[Column]:
    return [
        F.lit(SOURCE).alias("source"),
        F.lit(downloaded_at).alias("downloaded_at"),
        F.current_timestamp().alias("ingested_at"),
    ]


# 4. Replace the rejects for this download only. Other downloads stay as history,
# and rerunning the same download does not add its rejects twice.
def write_rejects(rejected: DataFrame, downloaded_at: datetime) -> None:
    (
        rejected.select("split_id", "raw_record", "reason", *audit_columns(downloaded_at))
        .write.mode("overwrite")
        .option(
            "replaceWhere",
            f"source = '{SOURCE}' AND downloaded_at = TIMESTAMP '{downloaded_at.isoformat()}'",
        )
        .saveAsTable(REJECTS_TABLE)
    )

# COMMAND ----------

# Table rows the download is allowed to delete: this source, inside its window.
def delete_scope(window_start: str | None) -> str:
    scope = f"target.source = '{SOURCE}'"
    if window_start:
        scope += f" AND target.execution_date >= DATE '{window_start}'"
    return scope


# Lists the rows the merge is about to delete, so cancellations are visible in the log.
def find_dropped(source_ids: DataFrame, window_start: str | None) -> list[str]:
    in_scope = spark.table(SPLITS_TABLE).alias("target").filter(delete_scope(window_start))
    dropped = in_scope.join(source_ids, "split_id", "left_anti")
    return [
        f"{row['ticker']} {row['execution_date']}"
        for row in dropped.select("ticker", "execution_date").collect()
    ]


# 5. Make the table match the download.
# Rejected ids are included with is_good = false: they are neither written nor
# deleted, so the last good copy of that split survives.
def merge_splits(
    good: DataFrame,
    rejected: DataFrame,
    window_start: str | None,
    downloaded_at: datetime,
    allow_delete: bool,
) -> list[str]:
    held = (
        rejected.filter(F.col("split_id").isNotNull())
        .select("split_id")
        .dropDuplicates()
        .join(good.select("split_id"), "split_id", "left_anti")
    )
    source = good.select(*COLUMNS, *audit_columns(downloaded_at)).withColumn(
        "is_good", F.lit(True)
    )
    source = source.unionByName(
        held.withColumn("is_good", F.lit(False)), allowMissingColumns=True
    )

    dropped = find_dropped(source.select("split_id"), window_start) if allow_delete else []

    written = [*COLUMNS, "source", "downloaded_at", "ingested_at"]
    values = {name: f"incoming.{name}" for name in written}

    merge = (
        DeltaTable.forName(spark, SPLITS_TABLE)
        .alias("target")
        .merge(
            source.alias("incoming"),
            "target.split_id = incoming.split_id AND target.source = "
            f"'{SOURCE}'",
        )
        .whenMatchedUpdate(condition="incoming.is_good", set=values)
        .whenNotMatchedInsert(condition="incoming.is_good", values=values)
    )
    if allow_delete:
        merge = merge.whenNotMatchedBySourceDelete(condition=delete_scope(window_start))
    merge.execute()

    return dropped

# COMMAND ----------

# 6. Check what is actually in the table.
def verify(rows_good: int, downloaded_at: datetime) -> None:
    table = spark.table(SPLITS_TABLE).filter(F.col("source") == SOURCE)
    result = table.agg(
        F.count("*").alias("rows"),
        F.countDistinct("split_id").alias("ids"),
        F.count_if(F.col("downloaded_at") == F.lit(downloaded_at)).alias("this_download"),
    ).first()

    if result["ids"] != result["rows"]:
        raise ValueError("Repeated split_id in the table")
    if result["this_download"] != rows_good:
        raise ValueError(
            f"Table has {result['this_download']} rows from this download, expected {rows_good}"
        )

# COMMAND ----------

# Runs steps 1 to 6 and returns (status, message).
# It adds to "details" as it goes, so a failure still logs what is known.
def load(details: dict) -> tuple[str, str]:
    meta_path = find_latest_meta()
    if meta_path is None:
        return "skipped", "No complete splits download in landing. Nothing loaded."
    print(f"Loading {meta_path}")

    records, meta = read_download(meta_path)
    downloaded_at = datetime.fromisoformat(meta["downloaded_at"])
    window_start = meta.get("window_start")
    details["downloaded_at"] = downloaded_at
    details["rows_expected"] = len(records)

    good, rejected = split_records(records)
    rows_good = good.count()
    rows_rejected = rejected.count()
    details["rows_rejected"] = rows_rejected

    # Rejects are written before the limit check, so a failed load shows why
    write_rejects(rejected, downloaded_at)
    if rows_good == 0 or rows_rejected > len(records) * MAX_REJECT_SHARE:
        raise ValueError(f"Rejected {rows_rejected} of {len(records)}. See {REJECTS_TABLE}.")

    warnings = []
    # A rejected record with no id cannot be matched to its table row,
    # so deleting anything this run could remove a split that still exists
    allow_delete = rejected.filter(F.col("split_id").isNull()).count() == 0
    if not allow_delete:
        warnings.append("deletes skipped: a rejected record has no id")

    dropped = merge_splits(good, rejected, window_start, downloaded_at, allow_delete)
    if dropped:
        warnings.append(f"deleted {len(dropped)}: {', '.join(dropped[:20])}")
    if rows_rejected:
        warnings.append(f"rejected {rows_rejected}")
    details["warnings"] = "; ".join(warnings) or None

    verify(rows_good, downloaded_at)
    details["rows_loaded"] = rows_good

    message = (
        f"Loaded {rows_good} splits, rejected {rows_rejected}, deleted {len(dropped)}."
    )
    return "success", message

# COMMAND ----------

def main() -> None:
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")
    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    started_at = datetime.now(timezone.utc)
    details: dict = {}

    try:
        status, message = load(details)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            error_message=f"{type(error).__name__}: {error}", **details,
        )
        raise  # the job must still fail so it can alert

    write_log(spark, run_id, TASK, started_at, status, **details)
    if details.get("warnings"):
        print(f"Warnings: {details['warnings']}")
    dbutils.notebook.exit(message)

# COMMAND ----------

main()
