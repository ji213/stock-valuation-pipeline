# Databricks notebook source
# Checks that the Massive key in the secret scope works. Prints no secrets.
import requests

key = dbutils.secrets.get(scope="stocks", key="massive_api_key")

response = requests.get(
    "https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/2026-12-23",
    params={"adjusted": "false"},
    headers={"Authorization": f"Bearer {key}"},
    timeout=30,
)

body = response.json()
print(response.status_code, body.get("status"), body.get("resultsCount"))
