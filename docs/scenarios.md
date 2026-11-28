# Failure scenarios tested (GA pipeline)

## C1 - Duplicates in silver (2017-05-31)
Injected 100 duplicate rows. DQ failed on unique_event_id (100) and row_count_vs_raw (+100); revenue and sessions still matched, so only uniqueness and reconciliation checks catch this. Fix: idempotent sp_load_silver, then sp_load_gold (freshness check forced it), then sp_run_dq.

## C2 - Missing day (2017-05-30)
Deleted silver for the day. sp_load_gold refused to run and wrote a FAILED audit row (gold fails closed, no zeros written). DQ failed 4 checks (row count vs raw, sessions, revenue, freshness); uniqueness, not-null and validity passed vacuously on empty data. Fix: rerun silver, gold, DQ in order.

## C3 - Schema drift (scratch tables)
Source changed amount from INT to STRING; naive INSERT failed on type mismatch. Pattern: SAFE_CAST good rows, quarantine bad rows with reason code. New column added with ALTER; explicit column lists keep loads working, positional INSERT SELECT * would break.