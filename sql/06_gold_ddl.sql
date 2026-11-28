CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` (
  event_date DATE, sessions INT64, visitors INT64, pageviews INT64,
  product_view_sessions INT64, add_to_cart_sessions INT64, checkout_sessions INT64, purchase_sessions INT64,
  orders INT64, distinct_order_ids INT64,
  revenue_usd NUMERIC, tax_usd NUMERIC, shipping_usd NUMERIC, aov_usd NUMERIC,
  conversion_rate FLOAT64, load_ts TIMESTAMP)
PARTITION BY event_date;

CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis_by_channel_device` (
  event_date DATE, channel_grouping STRING, device_category STRING,
  sessions INT64, visitors INT64, pageviews INT64,
  product_view_sessions INT64, add_to_cart_sessions INT64, checkout_sessions INT64, purchase_sessions INT64,
  orders INT64, distinct_order_ids INT64,
  revenue_usd NUMERIC, tax_usd NUMERIC, shipping_usd NUMERIC, aov_usd NUMERIC,
  conversion_rate FLOAT64, load_ts TIMESTAMP)
PARTITION BY event_date
CLUSTER BY channel_grouping, device_category;