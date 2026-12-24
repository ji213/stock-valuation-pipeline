# Databricks notebook source
# Saves one trading day of prices to the landing volume, unchanged.
# Leave the trading_date box empty to load yesterday (New York time).

import json
import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests

SOURCE = "massive"
BASE_URL = "https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks"
LANDING_ROOT = "/Volumes/workspace/bronze/landing/daily_prices"

# COMMAND ----------

# Which date to load
dbutils.widgets.text("trading_date", "", "Trading date (YYYY-MM-DD)")
requested = dbutils.widgets.get("trading_date").strip()

if requested:
    trading_date = date.fromisoformat(requested)
else:
    trading_date = datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=1)

print(f"Trading date: {trading_date}")

# COMMAND ----------

# Request the data. The key goes in a header so it is never part of the URL.
key = dbutils.secrets.get(scope="stocks", key="massive_api_key")

response = requests.get(
    f"{BASE_URL}/{trading_date.isoformat()}",
    params={"adjusted": "false"},
    headers={"Authorization": f"Bearer {key}"},
    timeout=60,
)
downloaded_at = datetime.now(timezone.utc)

# Fail the run on 401, 403, 429, 500 and so on
response.raise_for_status()
body = response.json()

if body.get("status") != "OK":
    raise ValueError(f"Unexpected status: {body.get('status')}")

# COMMAND ----------

# Weekends and holidays have no results: stop without saving anything
result_count = body.get("resultsCount", 0)

if result_count == 0:
    dbutils.notebook.exit(f"No prices for {trading_date}. Nothing saved.")

if body.get("adjusted") is not False:
    raise ValueError("Expected unadjusted prices")

# COMMAND ----------

# Save the original bytes, then the metadata. Each download gets its own file.
folder = f"{LANDING_ROOT}/source={SOURCE}/trading_date={trading_date.isoformat()}"
stamp = downloaded_at.strftime("%Y%m%dT%H%M%SZ")
data_path = f"{folder}/{stamp}.json"
meta_path = f"{folder}/{stamp}.meta.json"

os.makedirs(folder, exist_ok=True)

with open(data_path, "wb") as f:
    f.write(response.content)

metadata = {
    "source": SOURCE,
    "source_url": response.url,
    "downloaded_at": downloaded_at.isoformat(),
    "trading_date": trading_date.isoformat(),
    "result_count": result_count,
}

with open(meta_path, "w") as f:
    json.dump(metadata, f, indent=2)

print(f"Saved {result_count} results to {data_path}")
