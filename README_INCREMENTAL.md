# Citi Bike offline incremental patch

Based on the uploaded 2026-12-04 server source archive. Adds new files only. Keep the original single-month jobs and v1 model unchanged. Apply from ~/projects/bike-dw after checking no target filename already exists.

## Current batch (202502)

```bash
bash scripts/run_incremental.sh 202502 2025-01-02 2025-02-27 2025-02-15 2025-02-21 '2025-02-27 08:00:00' --prepared
```

--prepared requires the existing ODS and successful trip staging. --ingest is for a future new batch whose verified ZIP is already in /data/raw/citibike; it uploads raw files and builds ODS and trip staging. It does not download external data. Never reuse a raw directory of uncertain completeness. The pipeline requires existing canonical baseline tables and no concurrent writers. It stops at less than 8 GiB available before each new task. This threshold is a guard, not a guarantee against disk exhaustion mid-task.

## Outputs and publication policy

- DWD trip: append source_month using a new immutable Parquet partition location; reject duplicate ride_id across months.
- DWD event: merge new staging events with previous events from all months for every affected event_date; publish by partition metadata location switch.
- DWS hourly + ADS station daily: locally recompute affected event_date partitions only, then compare complete tables against a full recomputation. Preserve prior unaffected partitions.
- DIM/DQ: reuse existing month-scoped write and validations. No new repair rules.
- Period-wide ADS: six new tables named original_name_b202502. Recompute full analysis window because ranks, averages, distinct days and approximate medians are not generally additive. Profile dimension uses latest available monthly record per station within the window, with deterministic month ordering. Original January snapshot tables are left intact. Use the suffix for February cumulative analysis; no automatic BI aliases.
- ML: five new tables with suffix _b202502 and three models under /bike-dw/models/station_forecast/b202502. 100 stations chosen only from training-history window, min observed days >=90% of training-history dates. Seven warm-up days; Jan 9-Feb 15 train, Feb 16-21 validation, Feb 22-27 test. Same 17 features and 5 candidate models as original v1. Missing station-hour events provisionally zero-filled, with observed flag retained; fail if a whole platform hour is missing. DST windows explicitly rejected for the ML grid in this version. No claim of real future forecasts: prediction uses held-out historical target hour. Monthly repairs may still use future-in-month mapping observations.
- Final manifest: /bike-dw/warehouse/_incremental/completed_batches/b202502.json with dates, rows, affected dates, selected model, source hash and source months. No secrets or raw data in this patch.

## Resume, recovery and rollback

- Rerun the exact same pipeline command after investigating/fixing a failure. Successful steps are skipped using local .inc_state markers; retain these files. HDFS plans under /bike-dw/warehouse/_incremental/202502/a1 record old/new partition locations before changes. A failed partition publication can resume using the same attempt. Re-run the stage directly if necessary; do not use the old publish_dwd.py --resume.
- If the pipeline fails before a plan is recorded, it can create a fresh immutable candidate. Incomplete/orphan candidate directories may consume disk; do not delete until verified unreferenced. Do not run MSCK REPAIR TABLE or direct HDFS root scans to infer the canonical tables after location switching: use Hive table metadata. Old partitions are intentionally retained.
- A completed step marker means its original execution passed; this is not a scheduler or transactional lock across all external applications. Do not edit input data or business SQL mid-batch and reuse markers without checking. If local state is lost, partition journals can resume but existing ML outputs will refuse overwrite.
- Periodic ADS snapshots validate existing tables on retry. ML stages refuse existing partial outputs. If a feature or model write fails halfway, preserve the failed artifacts and resume with a fresh suffix (e.g. INC_SNAPSHOT=b202502_r2 before the same pipeline command). This reuses physical layer commits and builds new ADS and ML snapshots. Do not delete the old v1 models. Batch completion requires a new manifest.
- Rollback is **manual and only for the latest month**, in reverse order of started partition stages (daily, dws, event, trip); verify actual stage journals first. Example for a started stage: `bash scripts/run_spark.sh inc_publish.py daily --month 202502 --attempt a1 --rollback`. Old partition locations are restored; newly registered partitions are dropped. Hive managed-table DROP PARTITION may remove new partition data; original staging remains. The rollback does not remove ODS, DIM, DQ, model or snapshot tables, and an old completion manifest must not be treated as current after rollback. Whole-batch atomicity across Hive metadata and multiple tables is not provided. Do not allow consumers to read during partial publication/rollback. After all started publication stages are rolled back, set INC_ATTEMPT=a2 and INC_SNAPSHOT=b202502_r2 when retrying. Retain existing source staging and validated monthly DQ. If the failure concerns the monthly DQ or staging itself, investigate before retrying.
- For future months, keep chronological append-only policy. Corrections to already published source_month, out-of-order batch replacement, full automatic rollback across every layer and transactional publication are not implemented in this patch. These remain explicit items for engineering hardening, not silently dropped.

## Validation performed before delivery

Python AST/bytecode compilation and Bash syntax checks only. The authoring environment does not have a running Spark/HDFS/Hive cluster; all distributed runtime checks must execute on the server. No production performance claim.
