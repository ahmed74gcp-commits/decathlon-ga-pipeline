CREATE OR REPLACE PROCEDURE `project-d3292b1a-64bf-4af0-8b3.ops_ga.sp_load_silver`(v_run_date DATE)
BEGIN
  DECLARE v_shard STRING DEFAULT FORMAT_DATE('%Y%m%d', v_run_date);
  DECLARE v_started TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_src_rows, v_stg_rows, v_rejected, v_loaded, v_dups INT64;

  -- 1. Stage: flatten hits, derive columns, tag invalid rows
  CREATE OR REPLACE TEMP TABLE stg AS
  SELECT
    TO_HEX(MD5(CONCAT(s.fullVisitorId, '_', CAST(s.visitId AS STRING), '_',
                      CAST(h.hitNumber AS STRING)))) AS event_id,
    SAFE.PARSE_DATE('%Y%m%d', s.date) AS event_date,
    TIMESTAMP_ADD(TIMESTAMP_SECONDS(s.visitStartTime), INTERVAL h.time MILLISECOND) AS event_ts,
    CONCAT(s.fullVisitorId, '_', CAST(s.visitId AS STRING)) AS session_id,
    s.fullVisitorId AS full_visitor_id,
    s.visitId AS visit_id,
    h.hitNumber AS hit_number,
    h.type AS event_type,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.channelGrouping) AS channel_grouping,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.trafficSource.source) AS traffic_source,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.trafficSource.medium) AS traffic_medium,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.device.deviceCategory) AS device_category,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.device.browser) AS browser,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.device.operatingSystem) AS operating_system,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.geoNetwork.country) AS country,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.geoNetwork.region) AS region,
    `project-d3292b1a-64bf-4af0-8b3.ops_ga.clean_dim`(s.geoNetwork.city) AS city,
    h.page.pagePath AS page_path,
    h.eventInfo.eventCategory AS event_category,
    h.eventInfo.eventAction AS event_action,
    h.eventInfo.eventLabel AS event_label,
    h.isInteraction AS is_interaction,
    CASE COALESCE(h.eCommerceAction.action_type, '0')
      WHEN '0' THEN 'none'
      WHEN '1' THEN 'click_product_list'
      WHEN '2' THEN 'product_detail_view'
      WHEN '3' THEN 'add_to_cart'
      WHEN '4' THEN 'remove_from_cart'
      WHEN '5' THEN 'checkout'
      WHEN '6' THEN 'purchase'
      WHEN '7' THEN 'refund'
      WHEN '8' THEN 'checkout_option'
      ELSE 'other'
    END AS ecommerce_action,
    COALESCE(h.eCommerceAction.action_type = '6', FALSE) AS is_purchase,
    h.transaction.transactionId AS transaction_id,
    CAST(ROUND(SAFE_DIVIDE(h.transaction.transactionRevenue, 1000000), 2) AS NUMERIC)
      AS transaction_revenue_usd,
    ARRAY(
      SELECT AS STRUCT
        p.productSKU AS product_sku,
        p.v2ProductName AS product_name,
        p.v2ProductCategory AS product_category,
        CAST(ROUND(SAFE_DIVIDE(p.productPrice, 1000000), 2) AS NUMERIC) AS price_usd,
        p.productQuantity AS quantity
      FROM UNNEST(h.product) AS p
    ) AS products,
    CONCAT('ga_sessions_', v_shard) AS source_shard,
    CURRENT_TIMESTAMP() AS load_ts,
    -- helper columns, not loaded into silver
    CAST(ROUND(SAFE_DIVIDE(h.transaction.transactionTax, 1000000), 2) AS NUMERIC) AS transaction_tax_usd,
    CAST(ROUND(SAFE_DIVIDE(h.transaction.transactionShipping, 1000000), 2) AS NUMERIC) AS transaction_shipping_usd,
    s.date AS raw_date,
    CASE
      WHEN s.fullVisitorId IS NULL OR s.visitId IS NULL THEN 'NULL_SESSION_KEY'
      WHEN h.hitNumber IS NULL THEN 'NULL_HIT_NUMBER'
      WHEN SAFE.PARSE_DATE('%Y%m%d', s.date) IS NULL THEN 'BAD_DATE'
      WHEN SAFE.PARSE_DATE('%Y%m%d', s.date) != v_run_date THEN 'DATE_MISMATCH'
      WHEN h.type IS NULL
        OR h.type NOT IN ('PAGE','EVENT','TRANSACTION','ITEM','SOCIAL','APPVIEW','EXCEPTION')
        THEN 'UNKNOWN_EVENT_TYPE'
      WHEN h.transaction.transactionRevenue < 0 THEN 'NEGATIVE_REVENUE'
    END AS reject_reason
  FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_*` AS s, UNNEST(s.hits) AS h
  WHERE s._TABLE_SUFFIX = v_shard;

  -- 2. Idempotent load: replace the day's rows atomically
  BEGIN TRANSACTION;

  DELETE FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events` WHERE event_date = v_run_date;
  DELETE FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events_rejected` WHERE run_date = v_run_date;

  INSERT INTO `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
  SELECT * EXCEPT (raw_date, reject_reason)
  FROM stg
  WHERE reject_reason IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts) = 1;

  INSERT INTO `project-d3292b1a-64bf-4af0-8b3.silver_ga.events_rejected`
  SELECT v_run_date, reject_reason, full_visitor_id, visit_id, hit_number,
         event_type, raw_date, load_ts
  FROM stg
  WHERE reject_reason IS NOT NULL;

  COMMIT TRANSACTION;

  -- 3. Reconcile and audit
  SET v_src_rows = (
    SELECT SUM(ARRAY_LENGTH(hits))
    FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_*`
    WHERE _TABLE_SUFFIX = v_shard);
  SET v_stg_rows = (SELECT COUNT(*) FROM stg);
  SET v_rejected = (SELECT COUNTIF(reject_reason IS NOT NULL) FROM stg);
  SET v_loaded = (SELECT COUNT(*) FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
                  WHERE event_date = v_run_date);
  SET v_dups = v_stg_rows - v_rejected - v_loaded;

  INSERT INTO `project-d3292b1a-64bf-4af0-8b3.ops_ga.load_audit`
  VALUES (GENERATE_UUID(), 'ga_daily', 'silver', 'silver_ga.events', v_run_date,
          v_src_rows, v_rejected, v_dups, v_loaded,
          IF(v_src_rows = v_stg_rows, 'SUCCESS', 'MISMATCH'),
          v_started, CURRENT_TIMESTAMP());
END;