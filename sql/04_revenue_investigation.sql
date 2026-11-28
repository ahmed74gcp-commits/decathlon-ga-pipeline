-- Query 1: the raw session-level fields

SELECT
  ROUND(SUM(totals.transactionRevenue)/1e6, 2)      AS txn_revenue,
  ROUND(SUM(totals.totalTransactionRevenue)/1e6, 2) AS total_txn_revenue,
  SUM(totals.transactions)                          AS txn_count
FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_20170401`;


-- Query 2: the silver hit-level view
SELECT
  COUNT(*) AS hits_with_revenue,
  COUNT(DISTINCT CONCAT(session_id, '|', transaction_id)) AS distinct_txns,
  SUM(transaction_revenue_usd) AS sum_all_hits,
  COUNTIF(is_purchase) AS purchase_action_hits
FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
WHERE event_date = '2017-04-01' AND transaction_revenue_usd IS NOT NULL;


-- Query 3: where exactly the two sides disagree, session by session
SELECT
  COUNT(*) AS hits_with_revenue,
  COUNT(DISTINCT CONCAT(session_id, '|', transaction_id)) AS distinct_txns,
  SUM(transaction_revenue_usd) AS sum_all_hits,
  COUNTIF(is_purchase) AS purchase_action_hits
FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
WHERE event_date = '2017-04-01' AND transaction_revenue_usd IS NOT NULL;



-- 4.1
WITH raw_s AS (
  SELECT PARSE_DATE('%Y%m%d', _TABLE_SUFFIX) AS d,
         CONCAT(fullVisitorId, '_', CAST(visitId AS STRING)) AS session_id,
         CAST(ROUND(totals.totalTransactionRevenue/1e6, 2) AS NUMERIC) AS session_total_rev,
         CAST(ROUND(totals.transactionRevenue/1e6, 2) AS NUMERIC) AS session_rev,
         totals.transactions AS session_txns
  FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_*`
  WHERE _TABLE_SUFFIX BETWEEN '20170401' AND '20170407'
    AND (totals.totalTransactionRevenue IS NOT NULL OR totals.transactions IS NOT NULL)
),
slv AS (
  SELECT event_date AS d, session_id,
         SUM(transaction_revenue_usd) AS hit_rev,
         COUNT(*) AS hits_with_rev,
         COUNT(DISTINCT transaction_id) AS distinct_txn_ids
  FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
  WHERE event_date BETWEEN '2017-04-01' AND '2017-04-07'
    AND transaction_revenue_usd IS NOT NULL
  GROUP BY d, session_id
)
SELECT d, session_id, r.session_total_rev, r.session_rev, r.session_txns,
       s.hit_rev, s.hits_with_rev, s.distinct_txn_ids,
       s.hit_rev - r.session_total_rev AS diff
FROM raw_s r FULL OUTER JOIN slv s USING (d, session_id)
WHERE r.session_total_rev IS DISTINCT FROM s.hit_rev
ORDER BY d, session_id;

-- 4.2
SELECT transaction_id,
       COUNT(*) AS hits,
       COUNT(DISTINCT session_id) AS sessions,
       SUM(transaction_revenue_usd) AS total_rev,
       MIN(event_date) AS first_day,
       MAX(event_date) AS last_day
FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
WHERE event_date BETWEEN '2017-04-01' AND '2017-04-07'
  AND transaction_id IS NOT NULL
GROUP BY transaction_id
HAVING COUNT(*) > 1
ORDER BY total_rev DESC;