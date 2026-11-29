# ADR-004: DuckDB + dbt for the batch layer

## Status
Accepted

## Context
M4 asks for:
- Parquet landing of the topics;
- dbt staging models and SCD2 snapshots of customers and KYC tier;
- three marts: alert SLA, rule precision, and a point-in-time-correct customer risk 360;
- tests, a DQ gate and a publish step.

SPEC C1 forbids cloud accounts and paid services, and the 10 GB memory cap is mostly spent on Flink, Connect, Airflow
and Redpanda.

## Options considered
- **DuckDB file + dbt-duckdb over Parquet bronze.** Pros: in-process, zero cost, fast at this volume, and
  `read_parquet` reads bronze directly. Cons: a single writer; no table format, so no snapshot isolation or time
  travel; not how banks run warehouses.
- **Iceberg + catalog + engine (Spark/Trino).** Pros: a production-shaped lakehouse with ACID commits, time travel and
  schema evolution. Cons: two or three more JVM services in a spent budget, for an hourly batch over demo volumes.
- **Snowflake or BigQuery.** Pros: common in BFSI; Snowpipe Streaming. Cons: needs a cloud account and a paid service,
  which violates SPEC C1.

## Decision
Option 1.
- **Bronze.** Redpanda Connect ([lander.yaml](../../infra/connect/lander.yaml)) writes every topic verbatim as zstd
  Parquet: the raw value plus topic, partition, offset, key and broker timestamp. This is schema-on-read, so re-typing
  never means re-ingesting.
- **Sealing.** The DAG's `land` step ([batch.py](../../src/sentinel/batch.py)) atomically renames files untouched for
  10 s from `/lake/landing` to `/lake/raw`. dbt reads only `/lake/raw`, so it never sees a half-written file.
- **Staging.** [stg_txns_raw](../../dbt/models/staging/stg_txns_raw.sql) dedupes on (partition, offset), which
  collapses lander redeliveries. It never dedupes on `txn_id`, so `unique(txn_id)` still catches producer duplicates.
- **SCD2, two kinds of history.** [snapshots.yml](../../dbt/snapshots/snapshots.yml) defines `snap_customers` (check
  strategy) and `snap_kyc_tier` (timestamp strategy), which record what the warehouse saw at each run.
  [dim_customer_risk_360](../../dbt/models/marts/dim_customer_risk_360.sql) uses the complete `core.kyc_history` change
  log (business-valid time) instead, plus alerts and confirmed dispositions. Snapshots cannot reconstruct changes from
  before the first batch run, and the seed's KYC history starts in 2023.
  [assert_risk_360_point_in_time](../../dbt/tests/assert_risk_360_point_in_time.sql) checks that the intervals tile
  and that the tier is right at every source change instant.
- **Publish.** The marts have enforced dbt contracts. Publish swaps them into `marts_published` in one DuckDB
  transaction and exports Parquet.

## Consequences
- The batch layer is one DuckDB file plus Parquet directories on a Docker volume, with nothing else to operate.
- DuckDB allows one read-write process at a time. The DAG runs with `max_active_runs=1`, and e2e tests open the
  warehouse `read_only`.
- Every model is `materialized: table`, so each run rebuilds from all of bronze. Cost grows with history; incremental
  models are the first change to make.
- Snapshot system time and source valid time coexist. `snapshots.yml` says so, but it is still a trap for a new
  analyst.
- Bronze is plain files. Deleting or rewriting one is neither prevented nor recorded.

## What changes at 100x scale
- Volume: 5,000 TPS is 432 M transactions a day, about 130 GB a day of raw JSON at roughly 300 bytes each, before
  compression (estimate).
- Bronze and silver become Iceberg tables on S3 behind a Glue or REST catalog. They are written by a Flink or Kafka
  Connect Iceberg sink with exactly-once commits and partitioned by event date. Snapshot commits replace
  seal-by-rename.
- The warehouse becomes Snowflake (Snowpipe Streaming or Iceberg tables) or Trino/Athena. dbt models become
  incremental, and snapshots run in the warehouse.
- The valid-time approach to point-in-time dimensions stays, built incrementally.
- DuckDB stays for local development and CI on sampled partitions.
