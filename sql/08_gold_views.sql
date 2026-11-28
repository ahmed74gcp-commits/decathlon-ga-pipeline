CREATE OR REPLACE VIEW `project-d3292b1a-64bf-4af0-8b3.gold_ga.v_daily_kpis_compare` AS
SELECT
  t.event_date, t.sessions, t.orders, t.revenue_usd, t.aov_usd, t.conversion_rate,
  w.revenue_usd AS revenue_7d_ago,
  SAFE_DIVIDE(t.revenue_usd - w.revenue_usd, w.revenue_usd) AS revenue_pct_vs_7d,
  SAFE_DIVIDE(t.sessions - w.sessions, w.sessions) AS sessions_pct_vs_7d,
  m.revenue_usd AS revenue_1m_ago,
  SAFE_DIVIDE(t.revenue_usd - m.revenue_usd, m.revenue_usd) AS revenue_pct_vs_1m,
  SAFE_DIVIDE(t.sessions - m.sessions, m.sessions) AS sessions_pct_vs_1m
FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` t
LEFT JOIN `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` w ON w.event_date = DATE_SUB(t.event_date, INTERVAL 7 DAY)
LEFT JOIN `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` m ON m.event_date = DATE_SUB(t.event_date, INTERVAL 1 MONTH);