CREATE OR REPLACE PROCEDURE `project-d3292b1a-64bf-4af0-8b3.ops_ga.sp_load_gold`(v_run_date DATE)
BEGIN
  DECLARE v_run_id STRING DEFAULT GENERATE_UUID();
  DECLARE v_started TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_src INT64;
  DECLARE v_loaded INT64;

  -- Guard: silver must exist for this date (outside the transaction block on purpose)
  SET v_src = (SELECT COUNT(*) FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events` WHERE event_date = v_run_date);
  IF v_src = 0 THEN
    INSERT INTO `project-d3292b1a-64bf-4af0-8b3.ops_ga.load_audit`
      (run_id, pipeline, layer, target_table, run_date, source_rows, rejected_rows, duplicate_rows, loaded_rows, status, started_at, ended_at)
    VALUES (v_run_id, 'ga_daily', 'gold', 'gold_ga.daily_kpis', v_run_date, 0, 0, 0, 0, 'FAILED', v_started, CURRENT_TIMESTAMP());
    RAISE USING MESSAGE = CONCAT('No silver rows for ', CAST(v_run_date AS STRING), ' - gold load aborted');
  END IF;

  BEGIN
    BEGIN TRANSACTION;

    DELETE FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` WHERE event_date = v_run_date;
    DELETE FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis_by_channel_device` WHERE event_date = v_run_date;

    INSERT INTO `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis`
      (event_date, sessions, visitors, pageviews, product_view_sessions, add_to_cart_sessions, checkout_sessions,
       purchase_sessions, orders, distinct_order_ids, revenue_usd, tax_usd, shipping_usd, aov_usd, conversion_rate, load_ts)
    WITH a AS (
      SELECT
        COUNT(DISTINCT session_id) AS sessions,
        COUNT(DISTINCT full_visitor_id) AS visitors,
        COUNTIF(event_type = 'PAGE') AS pageviews,
        COUNT(DISTINCT IF(ecommerce_action = 'product_detail_view', session_id, NULL)) AS product_view_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'add_to_cart', session_id, NULL)) AS add_to_cart_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'checkout', session_id, NULL)) AS checkout_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'purchase', session_id, NULL)) AS purchase_sessions,
        COUNTIF(transaction_revenue_usd > 0) AS orders,
        COUNT(DISTINCT IF(transaction_revenue_usd > 0, transaction_id, NULL)) AS distinct_order_ids,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_revenue_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS revenue_usd,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_tax_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS tax_usd,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_shipping_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS shipping_usd
      FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
      WHERE event_date = v_run_date)
    SELECT v_run_date, sessions, visitors, pageviews, product_view_sessions, add_to_cart_sessions, checkout_sessions,
           purchase_sessions, orders, distinct_order_ids, revenue_usd, tax_usd, shipping_usd,
           SAFE_DIVIDE(revenue_usd, orders), SAFE_DIVIDE(purchase_sessions, sessions), CURRENT_TIMESTAMP()
    FROM a;

    INSERT INTO `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis_by_channel_device`
      (event_date, channel_grouping, device_category, sessions, visitors, pageviews, product_view_sessions,
       add_to_cart_sessions, checkout_sessions, purchase_sessions, orders, distinct_order_ids,
       revenue_usd, tax_usd, shipping_usd, aov_usd, conversion_rate, load_ts)
    WITH a AS (
      SELECT
        channel_grouping, device_category,
        COUNT(DISTINCT session_id) AS sessions,
        COUNT(DISTINCT full_visitor_id) AS visitors,
        COUNTIF(event_type = 'PAGE') AS pageviews,
        COUNT(DISTINCT IF(ecommerce_action = 'product_detail_view', session_id, NULL)) AS product_view_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'add_to_cart', session_id, NULL)) AS add_to_cart_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'checkout', session_id, NULL)) AS checkout_sessions,
        COUNT(DISTINCT IF(ecommerce_action = 'purchase', session_id, NULL)) AS purchase_sessions,
        COUNTIF(transaction_revenue_usd > 0) AS orders,
        COUNT(DISTINCT IF(transaction_revenue_usd > 0, transaction_id, NULL)) AS distinct_order_ids,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_revenue_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS revenue_usd,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_tax_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS tax_usd,
        CAST(COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_shipping_usd AS NUMERIC), 0)), 0) AS NUMERIC) AS shipping_usd
      FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events`
      WHERE event_date = v_run_date
      GROUP BY channel_grouping, device_category)
    SELECT v_run_date, channel_grouping, device_category, sessions, visitors, pageviews, product_view_sessions,
           add_to_cart_sessions, checkout_sessions, purchase_sessions, orders, distinct_order_ids,
           revenue_usd, tax_usd, shipping_usd, SAFE_DIVIDE(revenue_usd, orders),
           SAFE_DIVIDE(purchase_sessions, sessions), CURRENT_TIMESTAMP()
    FROM a;

    COMMIT TRANSACTION;

    SET v_loaded =
      (SELECT COUNT(*) FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` WHERE event_date = v_run_date) +
      (SELECT COUNT(*) FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis_by_channel_device` WHERE event_date = v_run_date);

    INSERT INTO `project-d3292b1a-64bf-4af0-8b3.ops_ga.load_audit`
      (run_id, pipeline, layer, target_table, run_date, source_rows, rejected_rows, duplicate_rows, loaded_rows, status, started_at, ended_at)
    VALUES (v_run_id, 'ga_daily', 'gold', 'gold_ga.daily_kpis', v_run_date, v_src, 0, 0, v_loaded, 'SUCCESS', v_started, CURRENT_TIMESTAMP());

  EXCEPTION WHEN ERROR THEN
    ROLLBACK TRANSACTION;
    INSERT INTO `project-d3292b1a-64bf-4af0-8b3.ops_ga.load_audit`
      (run_id, pipeline, layer, target_table, run_date, source_rows, rejected_rows, duplicate_rows, loaded_rows, status, started_at, ended_at)
    VALUES (v_run_id, 'ga_daily', 'gold', 'gold_ga.daily_kpis', v_run_date, v_src, 0, 0, 0, 'FAILED', v_started, CURRENT_TIMESTAMP());
    RAISE USING MESSAGE = @@error.message;
  END;
END;