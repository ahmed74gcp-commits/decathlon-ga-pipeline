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