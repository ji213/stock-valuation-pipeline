# Stock Valuation Pipeline

A personal project that ingests US stock prices and SEC financials, calculates valuation
metrics and shows which stocks look like good value. It is also a way to learn and demonstrate
Databricks, Spark and Delta Lake.

This is not investment advice.

## Status

The daily price pipeline into the bronze layer is built. Everything after bronze is planned.

| Part | State |
|---|---|
| Daily price ingest, load and verification | Built and run |
| Backfill over a date range | Built; history is being loaded a quarter at a time |
| Nightly job | Set up in Databricks, scheduled for 5 AM New York time |
| Landing cleanup | Written; runs in dry-run mode, so it deletes nothing yet |
| SEC financials, stock splits | Planned |
| Silver and gold layers, API, web app | Planned |

## Architecture

```mermaid
flowchart LR
    M[Massive API] --> L[(Landing volume<br/>raw JSON)]
    L --> B[(Bronze<br/>Delta tables)]
    B -.-> S[(Silver)]
    S -.-> G[(Gold)]
    G -.-> P[(Postgres)] -.-> F[FastAPI] -.-> R[React]
    E[SEC EDGAR] -.-> L
```

Solid arrows are built; dotted arrows are planned.

It runs on Databricks Free Edition with serverless compute.

## How the price pipeline works

1. **Ingest** downloads one day of prices for the whole US market and saves the response
   unchanged, with a small metadata file (source URL, download time, date, row count).
2. **Load** checks the file, separates bad records into a rejects table, writes the rest to
   bronze and reads the table back to confirm the counts.
3. **Cleanup** deletes landing files older than one year, only after the tables are confirmed
   to hold every record.

Design choices:

- **Safe to rerun.** Each load replaces one trading date (`replaceWhere`), so nothing is duplicated.
- **Raw data is kept unchanged**, so a failed load can be repeated without calling the API again.
- **Bad records are kept, not dropped.** The load fails if more than 1% of a file is rejected.
- **API limits are respected.** Calls are spaced out, and rate limits, server errors and timeouts
  are retried up to five times.
- **Ingest and load attempts are logged** to a table, including failures.
- **Prices are stored unadjusted.** Split adjustment belongs in the silver layer.

## Jobs

The jobs are configured in the Databricks UI and are not yet defined in this repository.

| Job | Trigger | Tasks | Dates |
|---|---|---|---|
| Nightly | Daily, 5 AM New York time | ingest, load, cleanup | Yesterday |
| Backfill | Manual | backfill ingest, load | `start_date` to `end_date` |

Every job takes `run_id` = `{{job.run_id}}`. In the backfill job, the load task runs even if
some downloads failed ("All done").

## Tables

| Table | Contents |
|---|---|
| `workspace.bronze.daily_prices` | One row per ticker per trading date |
| `workspace.bronze.daily_prices_rejects` | Records that failed validation, with the reason |
| `workspace.ops.pipeline_log` | One row per task attempt |

## Repository layout

```
notebooks/bronze/   ingest, backfill ingest, load and cleanup notebooks
notebooks/setup/    connection and API key check
src/                shared code: API calls and retries, logging, date ranges
sql/setup/          one-time table creation
sql/checks/         queries to validate loaded data and find failures
```

## Setup

You need a Databricks workspace and a [Massive](https://massive.com) API key.

1. Add this repository to Databricks as a Git folder.
2. Create a secret scope named `stocks` with the key `massive_api_key`.
3. Run `sql/setup/01_bronze.sql`, then `sql/setup/02_ops.sql`.
4. Run `notebooks/bronze/ingest_daily_prices`, then `load_daily_prices`. Both default to
   yesterday; set `trading_date` for another day.
5. Create the two jobs described above.

No API keys or market data are stored in this repository.
