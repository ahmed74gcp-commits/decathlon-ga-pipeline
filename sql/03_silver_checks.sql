WITH raw_s AS (
  SELECT PARSE_DATE('%Y%m%d', _TABLE_SUFFIX) AS d,
         CONCAT(fullVisitorId, '_', CAST(visitId AS STRING)) AS session_id,
         CAST(ROUND(totals.totalTransactionRevenue/1e6, 2) AS NUMERIC) AS raw_rev
  FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_*`
  WHERE _TABLE_SUFFIX BETWEEN '20170401' AND '20170407'
    AND totals.totalTransactionRevenue IS NOT NULL
),
slv AS (
  SELECT event_date AS d, session_id,
         SUM(transaction_revenue_usd) AS silver_rev,
         COUNT(*) AS rev_hits,
         COUNT(DISTINCT transaction_id) AS distinct_ids
  FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
  WHERE event_date BETWEEN '2017-04-01' AND '2017-04-07'
    AND transaction_revenue_usd IS NOT NULL
  GROUP BY d, session_id
),
recon AS (
  SELECT d, session_id, raw_rev, silver_rev,
    CASE
      WHEN raw_rev IS NULL OR silver_rev IS NULL THEN 'UNEXPLAINED_ONE_SIDED'
      WHEN raw_rev = silver_rev THEN 'MATCH'
      WHEN rev_hits > distinct_ids THEN 'EXPLAINED_REPEATED_TXN_ID'
      ELSE 'UNEXPLAINED_DIFF'
    END AS recon_status
  FROM raw_s r FULL OUTER JOIN slv s USING (d, session_id)
)
SELECT recon_status, COUNT(*) AS sessions, ROUND(SUM(silver_rev - raw_rev), 2) AS net_diff
FROM recon
GROUP BY recon_status
ORDER BY recon_status;