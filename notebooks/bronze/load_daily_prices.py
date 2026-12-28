# Databricks notebook source
# Loads one trading day of prices from the landing volume into bronze.
# Set start_date and end_date to load a range (backfill). Otherwise it loads
# trading_date, or yesterday (New York time) when that is empty too.
# Run sql/setup/01_bronze.sql and 02_ops.sql once before the first run.
# Execution starts at main(), called in the last cell.

import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.date_ranges import read_date_range, weekdays_between
from src.pipeline_log import write_log

SOURCE = "massive"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/daily_prices"
PRICES_TABLE = "workspace.bronze.daily_prices"
REJECTS_TABLE = "workspace.bronze.daily_prices_rejects"
TASK = "load_daily_prices"
MAX_FAILURES_IN_A_ROW = 3
MAX_REJECT_SHARE = 0.01  # fail the load above 1% rejected

# (column, API field, type, required)
FIELDS: list[tuple[str, str, str, bool]] = [
    ("open", "o", "double", True),
    ("high", "h", "double", True),
    ("low", "l", "double", True),
    ("close", "c", "double", True),
    ("volume", "v", "double", True),
    ("vwap", "vw", "double", False),
    ("trade_count", "n", "bigint", False),
]

# COMMAND ----------

# Which date to load: the override if given, otherwise yesterday in New York.
def resolve_trading_date(requested: str) -> date:
    if requested:
        return date.fromisoformat(requested)
    return datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=1)

# COMMAND ----------

# 1. Find the newest complete file pair. Returns None if nothing was downloaded.
def find_latest_files(trading_date: date) -> tuple[str, str] | None:
    folder = f"{LANDING_ROOT}/source={SOURCE}/trading_date={trading_date.isoformat()}"
    if not os.path.isdir(folder):
        return None

    names = set(os.listdir(folder))
    stamps = [
        name.removesuffix(".meta.json")
        for name in names
        if name.endswith(".meta.json")
    ]
    complete = [stamp for stamp in stamps if f"{stamp}.json" in names]
    if not complete:
        raise ValueError(f"No complete .json and .meta.json pair in {folder}")

    newest = max(complete)  # timestamp names sort correctly as text
    return f"{folder}/{newest}.json", f"{folder}/{newest}.meta.json"

# COMMAND ----------

# 2. Read both files and check the file as a whole. Any problem stops the load.
def read_and_check_files(
    data_path: str, meta_path: str, trading_date: date
) -> tuple[list[dict], dict]:
    with open(data_path, "rb") as f:
        body = json.load(f)
    with open(meta_path) as f:
        meta = json.load(f)

    records = body.get("results") or []

    if body.get("status") != "OK":
        raise ValueError(f"Unexpected status: {body.get('status')}")
    if body.get("adjusted") is not False:
        raise ValueError("Expected unadjusted prices")
    if not records:
        raise ValueError("File has no results")
    if not (len(records) == body.get("resultsCount") == meta.get("result_count")):
        raise ValueError(
            f"Row counts disagree: file {len(records)}, "
            f"resultsCount {body.get('resultsCount')}, metadata {meta.get('result_count')}"
        )
    if meta.get("trading_date") != trading_date.isoformat():
        raise ValueError(f"Metadata is for {meta.get('trading_date')}, not {trading_date}")

    return records, meta

# COMMAND ----------

# 3a. Turn each record into columns.
# raw_record keeps the record as text, so a reject shows what the source sent.
# For every field we add two columns:
#   <name>_text  the value exactly as text
#   <name>       the same value as a number, or null if it can't be converted
# get_json_object matches names by case, so "T" (ticker) and "t" (time) stay apart.
def parse_records(records: list[dict]) -> DataFrame:
    rows = []
    for record in records:
        rows.append((json.dumps(record),))  # (x,) is a row with one column
    parsed = spark.createDataFrame(rows, "raw_record STRING")

    parsed = parsed.withColumn("ticker", F.get_json_object("raw_record", "$.T"))

    for column, field, data_type, _ in FIELDS:
        text_column = f"{column}_text"
        parsed = parsed.withColumn(text_column, F.get_json_object("raw_record", f"$.{field}"))
        parsed = parsed.withColumn(column, F.expr(f"try_cast({text_column} AS {data_type})"))

    return parsed


# 3b. The rules a row must pass. Nothing is checked here; this only describes the checks.
# Each rule gives its message when the row breaks it, and null when the row is fine.
def build_rules() -> list[Column]:
    ticker = F.col("ticker")
    ticker_is_missing = ticker.isNull() | (F.trim(ticker) == "")
    rows_with_same_ticker = F.count("*").over(Window.partitionBy("ticker"))
    ticker_is_repeated = ticker.isNotNull() & (rows_with_same_ticker > 1)

    rules = [
        F.when(ticker_is_missing, F.lit("missing ticker")),
        F.when(ticker_is_repeated, F.lit("repeated ticker")),
    ]

    for column, _, _, required in FIELDS:
        has_no_number = F.col(column).isNull()
        has_text = F.col(f"{column}_text").isNotNull()

        if required:
            broken = has_no_number  # missing or unreadable
        else:
            broken = has_no_number & has_text  # unreadable only; missing is allowed

        rules.append(F.when(broken, F.lit(f"bad or missing {column}")))

    return rules


# 3c. Label each row with what is wrong with it, then separate good from bad.
def split_records(records: list[dict]) -> tuple[DataFrame, DataFrame]:
    parsed = parse_records(records)
    rules = build_rules()

    # concat_ws joins the messages and skips nulls, so a good row has an empty reason
    checked = parsed.withColumn("reason", F.concat_ws("; ", *rules))

    good = checked.filter(F.col("reason") == "")
    rejected = checked.filter(F.col("reason") != "")
    return good, rejected


# Stop before writing if too much of the file is bad.
def check_reject_limit(
    rejected: DataFrame, rows_loaded: int, rows_rejected: int, rows_expected: int
) -> None:
    if rows_loaded > 0 and rows_rejected <= rows_expected * MAX_REJECT_SHARE:
        return

    reasons = rejected.groupBy("reason").count().orderBy(F.col("count").desc()).take(5)
    summary = ", ".join(f"{r['reason']} ({r['count']})" for r in reasons)
    raise ValueError(f"Rejected {rows_rejected} of {rows_expected}: {summary}")

# COMMAND ----------

# Odd but readable values: report them and load anyway.
def find_warnings(good: DataFrame, rows_loaded: int, trading_date: date) -> list[str]:
    counts = good.agg(
        F.count_if(
            (F.col("open") <= 0) | (F.col("high") <= 0)
            | (F.col("low") <= 0) | (F.col("close") <= 0)
        ).alias("price of zero or less"),
        F.count_if(F.col("high") < F.col("low")).alias("high below low"),
        F.count_if(
            (F.col("open") > F.col("high")) | (F.col("open") < F.col("low"))
            | (F.col("close") > F.col("high")) | (F.col("close") < F.col("low"))
        ).alias("open or close outside high/low"),
    ).first().asDict()

    warnings = [f"{name}: {count}" for name, count in counts.items() if count]

    previous = (
        spark.table(PRICES_TABLE)
        .filter(F.col("trading_date") < F.lit(trading_date))
        .groupBy("trading_date")
        .count()
        .orderBy(F.col("trading_date").desc())
        .first()
    )
    if previous and rows_loaded < previous["count"] * 0.5:
        warnings.append(
            f"only {rows_loaded} rows, {previous['trading_date']} had {previous['count']}"
        )

    return warnings

# COMMAND ----------

# 4 and 5. Shape the columns and replace this date in both tables.
def replace_date(df: DataFrame, table: str, trading_date: date) -> None:
    (
        df.write.mode("overwrite")
        .option("replaceWhere", f"trading_date = '{trading_date.isoformat()}'")
        .saveAsTable(table)
    )


def write_tables(
    good: DataFrame, rejected: DataFrame, trading_date: date, downloaded_at: datetime
) -> None:
    common = [
        F.lit(SOURCE).alias("source"),
        F.lit(downloaded_at).alias("downloaded_at"),
        F.current_timestamp().alias("ingested_at"),
    ]
    day = F.lit(trading_date).alias("trading_date")

    # Rejects first. An empty DataFrame here correctly clears old rejects for the date.
    replace_date(
        rejected.select(day, "raw_record", "reason", *common),
        REJECTS_TABLE,
        trading_date,
    )
    replace_date(
        good.select("ticker", day, *[column for column, _, _, _ in FIELDS], *common),
        PRICES_TABLE,
        trading_date,
    )

# COMMAND ----------

# 6. Check what is actually in the tables.
def verify(trading_date: date, rows_expected: int, downloaded_at: datetime) -> None:
    this_date = F.col("trading_date") == F.lit(trading_date)
    prices = spark.table(PRICES_TABLE).filter(this_date)

    result = prices.agg(
        F.count("*").alias("rows"),
        F.countDistinct("ticker").alias("tickers"),
        F.count_if(F.col("downloaded_at") != F.lit(downloaded_at)).alias("other_download"),
    ).first()
    rejected_rows = spark.table(REJECTS_TABLE).filter(this_date).count()

    if result["rows"] + rejected_rows != rows_expected:
        raise ValueError(
            f"Loaded {result['rows']} + rejected {rejected_rows} != expected {rows_expected}"
        )
    if result["tickers"] != result["rows"]:
        raise ValueError("Repeated tickers in the table")
    if result["other_download"]:
        raise ValueError("Table holds rows from a different download")

# COMMAND ----------

# Runs steps 1 to 6 for one date and returns (status, message).
# It adds to "details" as it goes, so a failure still logs what is known.
def load(trading_date: date, details: dict) -> tuple[str, str]:
    files = find_latest_files(trading_date)
    if files is None:
        return "skipped", f"No landing files for {trading_date}. Nothing loaded."
    data_path, meta_path = files
    print(f"Loading {data_path}")

    records, meta = read_and_check_files(data_path, meta_path, trading_date)
    downloaded_at = datetime.fromisoformat(meta["downloaded_at"])
    details["downloaded_at"] = downloaded_at
    details["rows_expected"] = len(records)

    good, rejected = split_records(records)
    rows_loaded = good.count()
    rows_rejected = rejected.count()
    details["rows_rejected"] = rows_rejected
    check_reject_limit(rejected, rows_loaded, rows_rejected, len(records))

    details["warnings"] = "; ".join(find_warnings(good, rows_loaded, trading_date)) or None

    write_tables(good, rejected, trading_date, downloaded_at)
    verify(trading_date, len(records), downloaded_at)
    details["rows_loaded"] = rows_loaded

    message = f"Loaded {rows_loaded} rows for {trading_date}, rejected {rows_rejected}."
    return "success", message

# COMMAND ----------

# Loads one date and logs the outcome, success or not.
def run_date(trading_date: date, run_id: str) -> tuple[str, str]:
    started_at = datetime.now(timezone.utc)
    details: dict = {"trading_date": trading_date}

    try:
        status, message = load(trading_date, details)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            error_message=f"{type(error).__name__}: {error}", **details,
        )
        raise  # the job must still fail so it can alert

    write_log(spark, run_id, TASK, started_at, status, **details)
    if details.get("warnings"):
        print(f"Warnings for {trading_date}: {details['warnings']}")
    return status, message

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


# Loads each weekday that is not in the table yet, oldest first.
# One bad date does not stop the rest, but several in a row do.
def load_range(start: date, end: date, run_id: str) -> str:
    already = loaded_dates(start, end)
    needed = [day for day in weekdays_between(start, end) if day not in already]
    print(f"{len(already)} dates already loaded, {len(needed)} to check")

    counts = {"success": 0, "skipped": 0}
    failed: list[date] = []
    failures_in_a_row = 0

    for number, trading_date in enumerate(needed, start=1):
        try:
            status, message = run_date(trading_date, run_id)
        except Exception as error:
            print(f"[{number}/{len(needed)}] {trading_date}: FAILED {error}")
            failed.append(trading_date)
            failures_in_a_row += 1
            if failures_in_a_row >= MAX_FAILURES_IN_A_ROW:
                raise RuntimeError(f"{failures_in_a_row} failures in a row. Stopping.") from error
            continue

        failures_in_a_row = 0
        counts[status] += 1
        print(f"[{number}/{len(needed)}] {message}")

    summary = f"Loaded {counts['success']}, no files {counts['skipped']}, failed {len(failed)}."
    if failed:
        raise RuntimeError(f"{summary} Failed dates: {', '.join(map(str, failed))}")
    return summary

# COMMAND ----------

# Entry point: a date range if one is given, otherwise a single date.
def main() -> None:
    dbutils.widgets.text("trading_date", "", "Trading date (YYYY-MM-DD)")
    dbutils.widgets.text("start_date", "", "Start date (YYYY-MM-DD)")
    dbutils.widgets.text("end_date", "", "End date (YYYY-MM-DD)")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")

    requested = dbutils.widgets.get("trading_date").strip()
    start_text = dbutils.widgets.get("start_date").strip()
    end_text = dbutils.widgets.get("end_date").strip()
    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"

    if start_text or end_text:
        if requested:
            raise ValueError("Set trading_date or a date range, not both")
        start, end = read_date_range(start_text, end_text)
        message = load_range(start, end, run_id)
    else:
        _, message = run_date(resolve_trading_date(requested), run_id)

    dbutils.notebook.exit(message)

# COMMAND ----------

main()
