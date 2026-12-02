-- 11_backfill.sql
-- Seeds raw history and replays the daily path for 2017-04-01 .. 2017-05-31.
--
-- Before running:
--   1. Replace YOUR_PROJECT_ID everywhere in this file (and in sql/01 .. sql/10).
--   2. Run the definition files first: 01, 02, 05, 06, 07, 08 and 10.
--      (03, 04 and 09 are checks and investigations; run them after the data is loaded.)
-- Run each block on its own in the BigQuery console (location: US).
-- Test with a one-day range (change both dates) before running all 61 days.


-- ============================================================
-- Block 1: copy the raw daily shards from the public GA360 sample
-- ============================================================
FOR d IN (SELECT day FROM UNNEST(GENERATE_DATE_ARRAY('2017-04-01', '2017-05-31')) AS day) DO
  EXECUTE IMMEDIATE FORMAT("""
    CREATE OR REPLACE TABLE `YOUR_PROJECT_ID.raw_ga.ga_sessions_%s` AS
    SELECT * FROM `bigquery-public-data.google_analytics_sample.ga_sessions_%s`
  """, FORMAT_DATE('%Y%m%d', d.day), FORMAT_DATE('%Y%m%d', d.day));
END FOR;


-- ============================================================
-- Block 2: replay silver, gold and data-quality checks, in order, day by day.
-- sp_run_dq raises an error when a check fails, which stops the script at that day.
-- ============================================================
FOR d IN (SELECT day FROM UNNEST(GENERATE_DATE_ARRAY('2017-04-01', '2017-05-31')) AS day ORDER BY day) DO
  CALL `YOUR_PROJECT_ID.ops_ga.sp_load_silver`(d.day);
  CALL `YOUR_PROJECT_ID.ops_ga.sp_load_gold`(d.day);
  CALL `YOUR_PROJECT_ID.ops_ga.sp_run_dq`(d.day);
END FOR;


-- ============================================================
-- Optional, for the Beam / Dataflow path
-- Block 3: export the raw shards to the landing bucket as Avro, one folder per day.
-- Adjust the URI pattern to whatever your Beam job's --input glob expects.
-- Only run this on a fresh project: it uses overwrite = true, so it would replace any existing
-- landing files with the same names.
-- ============================================================
FOR d IN (SELECT day FROM UNNEST(GENERATE_DATE_ARRAY('2017-04-01', '2017-05-31')) AS day) DO
  EXECUTE IMMEDIATE FORMAT("""
    EXPORT DATA OPTIONS (
      uri = 'gs://YOUR_PROJECT_ID-landing/history/%s/%s/part-*.avro',
      format = 'AVRO',
      overwrite = true) AS
    SELECT * FROM `YOUR_PROJECT_ID.raw_ga.ga_sessions_%s`
  """, FORMAT_DATE('%Y%m', d.day), FORMAT_DATE('%Y%m%d', d.day), FORMAT_DATE('%Y%m%d', d.day));
END FOR;


-- ============================================================
-- Block 4: create the table the Beam job loads into.
-- The job uses CREATE_NEVER, so the table must exist. A CREATE TABLE AS SELECT gives
-- all-NULLABLE columns, which match the Beam schema (CREATE TABLE ... LIKE would copy
-- REQUIRED columns and make the load fail; see docs/scenarios.md, C7).
-- ============================================================
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.silver_ga.events_dataflow`
PARTITION BY event_date
CLUSTER BY event_type, country, device_category AS
SELECT * FROM `YOUR_PROJECT_ID.silver_ga.events` WHERE FALSE;
