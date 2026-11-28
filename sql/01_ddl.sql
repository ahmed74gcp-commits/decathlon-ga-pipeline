CREATE OR REPLACE FUNCTION `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(x STRING)
RETURNS STRING AS (
  IF(x IS NULL OR TRIM(x) = ''
       OR LOWER(TRIM(x)) IN ('(not set)', 'not available in demo dataset'),
     'Unknown', TRIM(x))
);

CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.silver_ga.events` (
  event_id STRING NOT NULL,
  event_date DATE NOT NULL,
  event_ts TIMESTAMP,
  session_id STRING NOT NULL,
  full_visitor_id STRING,
  visit_id INT64,
  hit_number INT64,
  event_type STRING,
  channel_grouping STRING,
  traffic_source STRING,
  traffic_medium STRING,
  device_category STRING,
  browser STRING,
  operating_system STRING,
  country STRING,
  region STRING,
  city STRING,
  page_path STRING,
  event_category STRING,
  event_action STRING,
  event_label STRING,
  is_interaction BOOL,
  ecommerce_action STRING,
  is_purchase BOOL,
  transaction_id STRING,
  transaction_revenue_usd NUMERIC,
  products ARRAY<STRUCT<product_sku STRING, product_name STRING, product_category STRING,
                        price_usd NUMERIC, quantity INT64>>,
  source_shard STRING,
  load_ts TIMESTAMP,
  transaction_tax_usd NUMERIC,
  transaction_shipping_usd NUMERIC
)
PARTITION BY event_date
CLUSTER BY event_type, country, device_category
OPTIONS (description = "GA360 hits flattened to event level, validated");

CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.silver_ga.events_rejected` (
  run_date DATE,
  reject_reason STRING,
  full_visitor_id STRING,
  visit_id INT64,
  hit_number INT64,
  event_type STRING,
  raw_date STRING,
  load_ts TIMESTAMP
)
PARTITION BY run_date;

CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.ops_ga.load_audit` (
  run_id STRING,
  pipeline STRING,
  layer STRING,
  target_table STRING,
  run_date DATE,
  source_rows INT64,
  rejected_rows INT64,
  duplicate_rows INT64,
  loaded_rows INT64,
  status STRING,
  started_at TIMESTAMP,
  ended_at TIMESTAMP
)
PARTITION BY run_date;