# Databricks notebook source
# Builds silver.daily_prices: bronze prices adjusted for stock splits.
# Each run does two writes:
#   1. replace the dates that are new or were reloaded in bronze, then
#   2. update past rows whose split factor is no longer right.
# If step 2 fails, the next run finds the same differences and finishes the job.
# Factors are always applied to raw bronze values, so they never compound.
# Prices and volume are rounded half up to 2 decimals.
# Set full_rebuild to true to replace the whole table.
# Run sql/setup/03_silver.sql once before the first run.
# Execution starts at main(), called in the last cell.

import uuid
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.pipeline_log import write_log

PRICES_TABLE = "workspace.bronze.daily_prices"
SPLITS_TABLE = "workspace.bronze.stock_splits"
SILVER_TABLE = "workspace.silver.daily_prices"
TASK = "build_silver_prices"
FACTOR_TOLERANCE = 1e-9  # relative; ignores floating point noise

# COMMAND ----------

# 1. The splits that count: those that have reached their date. A split listed
# twice for the same ticker, date and ratio counts once. Different ratios on one
# date are separate rows and both apply.
def applicable_splits(as_of: date) -> tuple[DataFrame, list[str]]:
    key = ["ticker", "execution_date", "split_from", "split_to"]
    grouped = (
        spark.table(SPLITS_TABLE)
        .filter(F.col("execution_date") <= F.lit(as_of))
        .groupBy(*key)
        .count()
    )
    repeated = [
        f"{row['ticker']} {row['execution_date']}"
        for row in grouped.filter(F.col("count") > 1)
        .join(spark.table(PRICES_TABLE).select("ticker").distinct(), "ticker", "left_semi")
        .orderBy(F.col("execution_date").desc())
        .collect()
    ]
    return grouped.select(*key), repeated

# COMMAND ----------

# 2. The factor for each ticker and date that has a later split: the product of
# split_from / split_to over all splits after that date. Other rows are 1.0.
def split_factors(splits: DataFrame) -> DataFrame:
    days = spark.table(PRICES_TABLE).select("ticker", "trading_date")
    later = days.join(splits, "ticker").filter(F.col("execution_date") > F.col("trading_date"))
    return later.groupBy("ticker", "trading_date").agg(
        F.product(F.col("split_from") / F.col("split_to")).alias("split_factor")
    )

# COMMAND ----------

# 3a. Dates that silver lacks, or that bronze has loaded again since.
def stale_dates() -> list[date]:
    bronze = spark.table(PRICES_TABLE).groupBy("trading_date").agg(
        F.max("ingested_at").alias("bronze_at")
    )
    silver = spark.table(SILVER_TABLE).groupBy("trading_date").agg(
        F.max("bronze_ingested_at").alias("silver_at")
    )
    stale = bronze.join(silver, "trading_date", "left").filter(
        F.col("silver_at").isNull() | (F.col("bronze_at") > F.col("silver_at"))
    )
    return [row["trading_date"] for row in stale.collect()]


def factor_differs(stored: str, expected: str) -> Column:
    return F.abs(F.col(stored) - F.col(expected)) > F.lit(FACTOR_TOLERANCE) * F.col(expected)


# 3b. Tickers where any stored factor is no longer right. This covers a split that
# just took effect, arrived late, was removed or had its ratio corrected.
# Only tickers with a split, or with a stored factor other than 1, can be wrong.
def changed_tickers(factors: DataFrame) -> list[str]:
    silver = spark.table(SILVER_TABLE).select("ticker", "trading_date", "split_factor")
    candidates = (
        factors.select("ticker")
        .union(silver.filter(F.col("split_factor") != 1.0).select("ticker"))
        .distinct()
    )
    expected = factors.withColumnRenamed("split_factor", "expected_factor")
    compared = (
        silver.join(candidates, "ticker", "left_semi")
        .join(expected, ["ticker", "trading_date"], "left")
        .fillna(1.0, subset=["expected_factor"])
    )
    wrong = compared.filter(factor_differs("split_factor", "expected_factor"))
    return [row["ticker"] for row in wrong.select("ticker").distinct().collect()]

# COMMAND ----------

# Silver rows, computed from bronze. Column order matches the table.
def adjusted_rows(prices: DataFrame, factors: DataFrame) -> DataFrame:
    joined = prices.join(factors, ["ticker", "trading_date"], "left").fillna(
        1.0, subset=["split_factor"]
    )
    factor = F.col("split_factor")
    # F.round rounds half up: 0.005 becomes 0.01
    return joined.select(
        "ticker",
        "trading_date",
        *[F.round(F.col(name) * factor, 2).alias(f"adj_{name}") for name in
          ["open", "high", "low", "close", "vwap"]],
        F.round(F.col("volume") / factor, 2).alias("adj_volume"),
        "split_factor",
        F.col("ingested_at").alias("bronze_ingested_at"),
    )

# COMMAND ----------

# Replaces the whole table in one commit.
def full_rebuild(factors: DataFrame) -> None:
    rows = adjusted_rows(spark.table(PRICES_TABLE), factors)
    rows.write.insertInto(SILVER_TABLE, overwrite=True)


# 4a. Replace whole dates, so a rerun cannot duplicate them and a ticker that
# disappeared from a reloaded date is removed.
def replace_dates(factors: DataFrame, dates: list[date]) -> None:
    listed = ", ".join(f"DATE '{day.isoformat()}'" for day in dates)
    rows = adjusted_rows(
        spark.table(PRICES_TABLE).filter(F.col("trading_date").isin(dates)), factors
    )
    (
        rows.write.mode("overwrite")
        .option("replaceWhere", f"trading_date IN ({listed})")
        .saveAsTable(SILVER_TABLE)
    )


# 4b. Recalculate past rows of the changed tickers. Only rows whose factor
# differs are updated.
def restate_tickers(factors: DataFrame, tickers: list[str]) -> None:
    prices = spark.table(PRICES_TABLE).filter(F.col("ticker").isin(tickers))
    (
        DeltaTable.forName(spark, SILVER_TABLE)
        .alias("target")
        .merge(
            adjusted_rows(prices, factors).alias("incoming"),
            "target.ticker = incoming.ticker AND target.trading_date = incoming.trading_date",
        )
        .whenMatchedUpdateAll(
            condition=factor_differs("target.split_factor", "incoming.split_factor")
        )
        .execute()
    )

# COMMAND ----------

# 5. Check the whole table against bronze.
def verify(factors: DataFrame) -> int:
    silver = spark.table(SILVER_TABLE)
    counts = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("ticker", "trading_date").alias("keys"),
    ).first()
    bronze_rows = spark.table(PRICES_TABLE).count()

    if counts["rows"] != counts["keys"]:
        raise ValueError("Repeated ticker and date in silver")
    if counts["rows"] != bronze_rows:
        raise ValueError(f"Silver has {counts['rows']} rows, bronze has {bronze_rows}")
    if stale_dates() or changed_tickers(factors):
        raise ValueError("Silver still differs from bronze after the write")
    return counts["rows"]

# COMMAND ----------

# Runs steps 1 to 5 and returns (status, message).
def build(rebuild: bool, details: dict) -> tuple[str, str]:
    as_of = spark.table(PRICES_TABLE).agg(F.max("trading_date")).first()[0]
    if as_of is None:
        raise ValueError(f"{PRICES_TABLE} is empty")
    details["trading_date"] = as_of

    splits, repeated = applicable_splits(as_of)
    factors = split_factors(splits)

    if rebuild:
        full_rebuild(factors)
        scope = "full rebuild"
    else:
        dates = stale_dates()
        if dates:
            replace_dates(factors, dates)
        tickers = changed_tickers(factors)  # after step 1, so new rows are already right
        if tickers:
            restate_tickers(factors, tickers)
        if not dates and not tickers:
            return "skipped", "Silver is already up to date."
        scope = f"{len(dates)} dates, {len(tickers)} restated tickers"

    rows = verify(factors)
    details["rows_expected"] = rows
    details["rows_loaded"] = rows

    if repeated:
        details["warnings"] = (
            f"identical splits counted once ({len(repeated)}): {', '.join(repeated[:20])}"
        )
        print(details["warnings"])

    return "success", f"Built silver through {as_of}: {scope}. {rows} rows in the table."

# COMMAND ----------

def main() -> None:
    dbutils.widgets.dropdown("full_rebuild", "false", ["false", "true"], "Full rebuild")
    dbutils.widgets.text("run_id", "", "Job run ID (blank for manual runs)")
    run_id = dbutils.widgets.get("run_id").strip() or f"manual-{uuid.uuid4()}"
    started_at = datetime.now(timezone.utc)
    details: dict = {}

    try:
        status, message = build(dbutils.widgets.get("full_rebuild") == "true", details)
    except Exception as error:
        write_log(
            spark, run_id, TASK, started_at, "failed",
            error_message=f"{type(error).__name__}: {error}", **details,
        )
        raise  # the job must still fail so it can alert

    write_log(spark, run_id, TASK, started_at, status, **details)
    dbutils.notebook.exit(message)

# COMMAND ----------

main()
