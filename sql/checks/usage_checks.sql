-- Compute usage as percentages. Run each query by itself.
-- Databricks publishes no Free Edition quota number, so these percentages compare
-- your usage with itself. They do NOT show how much quota is left.
-- Queries 1 and 2 need system.billing.usage, which may not be available on Free Edition.

-- 1. Each day as a percentage of your busiest day in the last 30.
--    If compute is ever shut off for quota, that day's total is your rough limit.
WITH daily AS (
  SELECT usage_date, SUM(usage_quantity) AS dbus
  FROM system.billing.usage
  WHERE usage_unit = 'DBU'
    AND usage_date >= date_sub(current_date(), 30)
  GROUP BY usage_date
)
SELECT usage_date,
       ROUND(dbus, 3) AS dbus,
       ROUND(100 * dbus / MAX(dbus) OVER (), 1) AS pct_of_busiest_day
FROM daily
ORDER BY usage_date DESC;

-- 2. What used the compute: each item's share of its day.
SELECT usage_date,
       billing_origin_product AS product,
       usage_metadata.job_id AS job_id,
       usage_metadata.notebook_id AS notebook_id,
       usage_metadata.warehouse_id AS warehouse_id,
       ROUND(SUM(usage_quantity), 3) AS dbus,
       ROUND(100 * SUM(usage_quantity)
             / SUM(SUM(usage_quantity)) OVER (PARTITION BY usage_date), 1) AS pct_of_day
FROM system.billing.usage
WHERE usage_unit = 'DBU'
  AND usage_date >= date_sub(current_date(), 7)
GROUP BY ALL
ORDER BY usage_date DESC, dbus DESC;

-- 3. Works without system tables: each pipeline task's share of logged run time.
--    This is time, not cost, and misses queries, ad hoc notebooks and cluster startup.
SELECT CAST(started_at AS DATE) AS run_date_utc,
       task,
       SUM(timestampdiff(SECOND, started_at, finished_at)) AS seconds,
       ROUND(100 * SUM(timestampdiff(SECOND, started_at, finished_at))
             / SUM(SUM(timestampdiff(SECOND, started_at, finished_at)))
                 OVER (PARTITION BY CAST(started_at AS DATE)), 1) AS pct_of_day
FROM workspace.ops.pipeline_log
WHERE started_at >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY ALL
ORDER BY run_date_utc DESC, seconds DESC;
