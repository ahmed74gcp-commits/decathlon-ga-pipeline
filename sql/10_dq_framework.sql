CREATE TABLE IF NOT EXISTS `project-d3292b1a-64bf-4af0-8b3.ops_ga.dq_results` (
  run_id STRING, run_date DATE, layer STRING, check_name STRING, dimension STRING,
  expected STRING, actual STRING, status STRING, checked_at TIMESTAMP)
PARTITION BY run_date;

CREATE OR REPLACE PROCEDURE `project-d3292b1a-64bf-4af0-8b3.ops_ga.sp_run_dq`(v_run_date DATE)
BEGIN
  DECLARE v_run_id STRING DEFAULT GENERATE_UUID();
  DECLARE v_raw INT64;
  DECLARE v_silver INT64;
  DECLARE v_dups INT64;
  DECLARE v_null_keys INT64;
  DECLARE v_neg_rev INT64;
  DECLARE v_bad_action INT64;
  DECLARE v_s_sessions INT64;
  DECLARE v_g_sessions INT64;
  DECLARE v_s_rev NUMERIC;
  DECLARE v_g_rev NUMERIC;
  DECLARE v_s_load TIMESTAMP;
  DECLARE v_g_load TIMESTAMP;
  DECLARE v_fails INT64;

  EXECUTE IMMEDIATE FORMAT(
    "SELECT SUM(ARRAY_LENGTH(hits)) FROM `project-d3292b1a-64bf-4af0-8b3.raw_ga.ga_sessions_%s`",
    FORMAT_DATE('%Y%m%d', v_run_date)) INTO v_raw;

  SET (v_silver, v_dups, v_null_keys, v_neg_rev, v_bad_action, v_s_sessions, v_s_rev, v_s_load) = (
    SELECT AS STRUCT
      COUNT(*),
      COUNT(*) - COUNT(DISTINCT event_id),
      COUNTIF(event_id IS NULL OR session_id IS NULL OR event_date IS NULL),
      COUNTIF(transaction_revenue_usd < 0),
      COUNTIF(ecommerce_action IS NULL OR ecommerce_action NOT IN
        ('none','click_product_list','product_detail_view','add_to_cart','remove_from_cart','checkout','purchase','refund','checkout_option')),
      COUNT(DISTINCT session_id),
      COALESCE(SUM(IF(transaction_revenue_usd > 0, CAST(transaction_revenue_usd AS NUMERIC), 0)), 0),
      MAX(load_ts)
    FROM `project-d3292b1a-64bf-4af0-8b3.silver_ga.events` WHERE event_date = v_run_date);

  SET (v_g_sessions, v_g_rev, v_g_load) = (
    SELECT AS STRUCT sessions, revenue_usd, load_ts
    FROM `project-d3292b1a-64bf-4af0-8b3.gold_ga.daily_kpis` WHERE event_date = v_run_date);

  INSERT INTO `project-d3292b1a-64bf-4af0-8b3.ops_ga.dq_results`
    (run_id, run_date, layer, check_name, dimension, expected, actual, status, checked_at)
  VALUES
    (v_run_id, v_run_date, 'silver', 'row_count_vs_raw', 'reconciliation', CAST(v_raw AS STRING), CAST(v_silver AS STRING), IF(v_raw = v_silver, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'silver', 'unique_event_id', 'uniqueness', '0', CAST(v_dups AS STRING), IF(v_dups = 0, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'silver', 'not_null_keys', 'completeness', '0', CAST(v_null_keys AS STRING), IF(v_null_keys = 0, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'silver', 'no_negative_revenue', 'validity', '0', CAST(v_neg_rev AS STRING), IF(v_neg_rev = 0, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'silver', 'known_ecommerce_action', 'validity', '0', CAST(v_bad_action AS STRING), IF(v_bad_action = 0, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'gold', 'sessions_vs_silver', 'reconciliation', CAST(v_s_sessions AS STRING), CAST(v_g_sessions AS STRING), IF(v_s_sessions = v_g_sessions, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'gold', 'revenue_vs_silver', 'reconciliation', CAST(v_s_rev AS STRING), CAST(v_g_rev AS STRING), IF(v_s_rev = v_g_rev, 'PASS', 'FAIL'), CURRENT_TIMESTAMP()),
    (v_run_id, v_run_date, 'gold', 'gold_not_older_than_silver', 'freshness', CAST(v_s_load AS STRING), CAST(v_g_load AS STRING), IF(v_g_load >= v_s_load, 'PASS', 'FAIL'), CURRENT_TIMESTAMP());

  SET v_fails = (SELECT COUNTIF(status = 'FAIL') FROM `project-d3292b1a-64bf-4af0-8b3.ops_ga.dq_results` WHERE run_id = v_run_id AND run_date = v_run_date);
  IF v_fails > 0 THEN
    RAISE USING MESSAGE = CONCAT('DQ failed for ', CAST(v_run_date AS STRING), ': ', CAST(v_fails AS STRING), ' check(s) failed - see ops_ga.dq_results run_id ', v_run_id);
  END IF;
END;