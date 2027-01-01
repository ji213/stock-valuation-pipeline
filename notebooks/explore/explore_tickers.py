# Databricks notebook source
# Exploration only: pulls the Massive ticker list and shows which IDs are missing.
# Writes nothing to landing or tables. Rerun with active=false to see delisted tickers.

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

from src.massive_api import get_with_retries

URL = "https://api.massive.com/v3/reference/tickers"
PAGE_SIZE = 1000  # the documented maximum
MAX_PAGES = 100  # stops a next_url loop that never ends

# An explicit schema, so a column that is empty everywhere still shows up
COLUMNS = [
    "ticker", "name", "market", "locale", "primary_exchange", "type", "currency_name",
    "cik", "composite_figi", "share_class_figi", "last_updated_utc", "delisted_utc",
]
SCHEMA = StructType(
    [StructField(c, StringType()) for c in COLUMNS] + [StructField("active", BooleanType())]
)

# COMMAND ----------

dbutils.widgets.dropdown("active", "true", ["true", "false"], "Active")

api_key = dbutils.secrets.get(scope="stocks", key="massive_api_key")
url = URL
params = {"market": "stocks", "active": dbutils.widgets.get("active"), "limit": PAGE_SIZE}

records = []
pages = 0
while url:
    if pages == MAX_PAGES:
        raise RuntimeError(f"More than {MAX_PAGES} pages")
    body = get_with_retries(url, api_key, params, label=f"tickers page {pages + 1}").json()
    if body.get("status") != "OK":
        raise RuntimeError(f"Unexpected status: {body.get('status')}")
    records.extend(body.get("results") or [])
    pages += 1
    print(f"Page {pages}: {len(records)} tickers so far")
    url = body.get("next_url")
    params = None  # next_url already carries the query

# COMMAND ----------

# Did the API send any field we didn't expect?
seen = {key for record in records for key in record}
print("Not in schema:", seen - set(SCHEMA.fieldNames()))
print("Never sent:", set(SCHEMA.fieldNames()) - seen)

tickers = spark.createDataFrame(
    [tuple(record.get(name) for name in SCHEMA.fieldNames()) for record in records],
    SCHEMA,
)
display(tickers.limit(20))

# COMMAND ----------

# How many tickers of each type are missing each ID (null or blank)
def missing(column: str):
    is_missing = F.col(column).isNull() | (F.trim(F.col(column)) == "")
    return F.sum(is_missing.cast("int")).alias(f"missing_{column}")

display(
    tickers.groupBy("type")
    .agg(F.count("*").alias("tickers"), missing("cik"), missing("composite_figi"), missing("share_class_figi"))
    .orderBy(F.desc("tickers"))
)

# COMMAND ----------

# Is any ticker or share class FIGI repeated?
for column in ["ticker", "share_class_figi"]:
    repeated = (
        tickers.where(F.col(column).isNotNull())
        .groupBy(column)
        .agg(F.count("*").alias("rows"), F.collect_set("ticker").alias("tickers"))
        .where("rows > 1")
    )
    print(f"Repeated {column}: {repeated.count()}")
    display(repeated.limit(50))
