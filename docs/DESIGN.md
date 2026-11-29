# txn-sentinel - design notes

This document covers what the ADRs do not: how the system behaves when things fail, what has to change to reach
10,000 TPS, a rough cloud cost, and the path to a managed production stack. Statements marked **tested** were
exercised on the build VM (4 vCPU / 16 GB, all compose profiles up); statements marked **estimate** were not measured.

## 1. Data flow and guarantees in one table

| Hop | Delivery | Duplicate handling | Code |
|---|---|---|---|
| generator -> `txns.raw` | idempotent producer, `acks=all` implied by idempotence, contract-validated | n/a (producer dedup per session) | [generator.py](../src/sentinel/generator.py) |
| Postgres -> `cdc.*` | Debezium, at-least-once, replication slot `sentinel_cdc` | versioned tables in Flink keyed by PK; staging takes latest by offset | [core-banking.json](../infra/debezium/core-banking.json) |
| `txns.raw` -> Flink -> `alerts.v1` | checkpointed state (10 s, RocksDB, incremental), at-least-once sink | `alert_id = sha256(rule, version, evidence)` | [detection.sql](../infra/flink/sql/detection.sql) |
| `alerts.v1` -> `case_mgmt.alerts` | offsets committed after the DB transaction | PK + `ON CONFLICT DO NOTHING` | [alert_sink.py](../src/sentinel/alert_sink.py) |
| topics -> Parquet landing | Redpanda Connect, at-least-once, nack on encode failure | staging dedupes on (partition, offset) | [lander.yaml](../infra/connect/lander.yaml), [stg_txns_raw.sql](../dbt/models/staging/stg_txns_raw.sql) |
| landing -> bronze -> marts | atomic rename of settled files; full dbt rebuild per run | `create or replace` publish in one transaction | [batch.py](../src/sentinel/batch.py) |

## 2. Failure modes and recovery

### Broker down
- **Tested (twice):** Redpanda stopped for 30 s with the generator at 50 TPS. No container restarted and nobody
  intervened. 60 s after the broker came back, `txns.raw` and `txns.enriched` were both growing at ~51 records/s, the
  Flink job was RUNNING, the alert sink's consumer lag was 0 and the lander's was one batch (56 records).
- Why it works: the producer retries until `message.timeout.ms` (librdkafka default 300 s) with idempotence, so
  retries cannot reorder or duplicate within a partition. Flink's restart strategy restores operator state and Kafka
  offsets from the last completed checkpoint, so nothing is skipped; anything re-emitted gets the same `alert_id`.
- What is not covered: this is a single broker with replication factor 1. Losing its disk loses data. Production
  needs RF 3, `min.insync.replicas=2`, rack-aware placement ([ADR-001](adr/ADR-001-redpanda-over-kafka.md)).

### Flink restart from checkpoint
- **Tested:** `docker kill` of the TaskManager, then `docker start` 3 s later (standing in for the orchestrator; the
  compose `restart: unless-stopped` policy does not fire after a manual kill). The JobManager noticed within ~15 s,
  the job went RESTARTING and was RUNNING again about 20 s after the kill, restored from checkpoint 36. The alert sink counted 2 duplicate alerts
  (`alerts_duplicate_total`) and the database still had one row per `alert_id`.
- Checkpoints go to the `flink-data` volume every 10 s. The worst case after a TaskManager loss is re-processing about
  10 s of input plus the 5 s watermark buffer; duplicates are absorbed downstream ([ADR-008](adr/ADR-008-idempotent-sinks-over-exactly-once.md)).
- **Not covered:** JobManager loss. There is no HA, so the job disappears; `make up` re-runs
  [submit.sh](../infra/flink/submit.sh), which submits a fresh job reading from the committed group offsets with
  empty state. MATCH_RECOGNIZE windows then start from scratch, so a pattern spanning the restart can be missed or
  produce an overlapping alert with a different id. Production: JobManager HA and resubmission from the latest
  retained checkpoint or a savepoint.

### Poison message
- `txns.raw`: the producer validates every record against the registered contract and exits on a violation, so a
  well-behaved producer cannot send one. A rogue non-JSON record is skipped by Flink's `json.ignore-parse-errors`
  without a trace; a record without `event_ts` sorts at epoch 0 and lands in `txns.late`. A DLQ (route parse failures
  of a `raw`-format source to `txns.dlq`) is the production fix.
- `alerts.v1`: a malformed alert raises in the sink, the container restarts (`restart: unless-stopped`) and fails
  again on the same offset - a visible crash loop and growing consumer lag on the dashboard, not silent loss. A DLQ
  topic for alerts that fail validation is the fix.
- Landing: a batch that fails Parquet encoding is nacked (`reject_errored`) and retried, so the lander stalls and its
  consumer lag grows, rather than writing a bad file.
- Batch: bad data that does land is caught by dbt tests; the gate blocks publish and writes `dq_incidents`. **Tested**
  by the corrupted-batch e2e test.

### Schema change
- `txns.raw` is registered as `txns.raw-value` with BACKWARD compatibility
  ([ADR-010](adr/ADR-010-json-schema-data-contract.md)). Adding an optional field is the expected evolution: the
  generator validates against the latest registered version, Flink ignores undeclared JSON fields, and dbt staging
  extracts fields by name, so nothing downstream breaks. Renaming or retyping a field is what the compatibility
  check refuses: `make schema-demo` registers a v2 with an optional `merchant_category` and has `amount` as a string
  rejected with HTTP 409 (**tested** in [test_s2_schema_evolution.py](../tests/e2e/test_s2_schema_evolution.py),
  which also sends a v2 event through the unchanged Flink job).
- CDC: Debezium emits the new column in `after`; Flink declares only the columns it uses; dbt staging reads by key.
  A column rename would surface as `not_null` failures in staging, and the gate would hold the previous marts.
- Marts carry enforced dbt contracts, so a change to a published column's name or type fails the build instead of
  silently changing the interface.

### Replay
- Stream: replaying `txns.raw` through a job restored from a checkpoint or savepoint reproduces the same matches and
  therefore the same `alert_id`s; the sink ignores them. **Tested** for single alerts (the e2e test publishes the same
  alert three times and finds one alert and one case).
- Lake: the lander is at-least-once; staging collapses redeliveries on Kafka coordinates, never on business keys,
  so a producer that re-sends a txn id with different content is still caught by `unique(txn_id)`. This found a real
  bug during the build: a restarted generator with a fixed seed replayed 4,040 txn ids and the gate blocked publish.
  The generator now picks a fresh seed per start unless `--seed` is given.
- Batch: every DAG run rebuilds from bronze and publishes atomically, so re-running a DAG is safe.

### Other dependencies
- Postgres down: the alert sink crashes and restarts from its last committed offset; Debezium's slot retains WAL
  until it reconnects; the API returns 500s. Nothing is lost, but case management is unavailable.
- Airflow down: the lander keeps writing to landing; the next run seals everything that settled. **Tested** the
  opposite pressure during the build: the Airflow container was OOM-killed at 1.5 GB because DuckDB sizes itself to
  the host's RAM; fixed by `memory_limit: 512MB` in [profiles.yml](../dbt/profiles.yml) and one webserver worker.

## 3. Scaling to 10,000 TPS

10,000 TPS is 200 times the default. Sizes below are **estimates** at ~400 bytes per JSON txn.

| Component | Today | At 10,000 TPS |
|---|---|---|
| Broker | 1 Redpanda node, `txns.raw` 3 partitions | 3+ brokers, RF 3, ~48 partitions keyed by account (4 MB/s ingress, trivial throughput; ~2.4 TB per week of retention before replication, estimate) |
| Flink | parallelism 1, one 1.6 GB TaskManager | parallelism ~16-32, RocksDB on local SSD, checkpoints to S3, watermark alignment across partitions |
| R4 state | `RANGE 30 DAY` OVER window keeps every retail txn for 30 days per account | not viable: 30 days at 10k TPS is ~26 billion rows (estimate). Replace with a per-account quantile sketch in a `KeyedProcessFunction`, or a batch-computed baseline served through a lookup join |
| R1-R3 state | MATCH_RECOGNIZE partials per account | fine: bounded by 10 min / 24 h (structuring band only) / 60 min |
| Temporal join | versioned customers/accounts in state | grows with the customer base, not TPS (tens of GB for tens of millions of accounts, estimate) |
| Alert sink | one consumer, batched inserts | still small: alerts are orders of magnitude rarer than txns; add consumers per partition |
| Lake | Parquet per topic per 5 s batch; dbt rebuilds everything each run | Iceberg tables partitioned by hour; dbt incremental models; compaction |
| Warehouse | DuckDB file, single writer | Snowflake or Trino on Iceberg |
| Orchestration | Airflow standalone, SQLite, `dags test` | MWAA or Astronomer, Celery/Kubernetes executor, dbt run per model group |

The rules themselves need tuning before the platform: at 10,000 TPS, fixed thresholds per segment produce alert
volumes no investigation team can work. `fct_rule_precision` is the feedback loop for that
([ADR-012](adr/ADR-012-rules-before-ml.md)).

## 4. Rough AWS cost at 10,000 TPS (estimate)

Order-of-magnitude list-price arithmetic for ap-south-1 (Mumbai, for data residency), not a quote. Assumptions:
24x7 streaming, 7-day broker retention, hourly batch runs.

| Item | Sizing assumption | Monthly (estimate) |
|---|---|---|
| Amazon MSK | 3 x kafka.m7g.large + ~8 TB storage | ~$1,000 |
| Managed Service for Apache Flink | ~16 KPU | ~$1,500 |
| RDS PostgreSQL (case management) | db.r6g.large Multi-AZ + 200 GB | ~$500 |
| MSK Connect (Debezium) | 2 MCU | ~$150 |
| S3 + Iceberg | ~70 GB/day compressed Parquet, growing | ~$50, plus ~$50 per month of history |
| Snowflake | Small warehouse ~15 min per hourly run + Snowpipe Streaming | ~$1,000-1,500 |
| MWAA | small environment | ~$400 |
| Monitoring (Managed Prometheus/Grafana) | | ~$200 |
| **Total** | | **~$5,000 per month** |

The largest levers are Flink KPUs (driven by R4's state design) and Snowflake warehouse minutes (driven by whether
dbt models are incremental).

## 5. Production migration path

| Local component | Managed target | What changes |
|---|---|---|
| Redpanda + Schema Registry | Amazon MSK or Confluent Cloud; Confluent Schema Registry or AWS Glue SR | Kafka API unchanged. Registry API differs for Glue; JSON Schema support should be confirmed for the chosen registry. RF 3, TLS + SASL/IAM, ACLs per service. |
| Debezium on Kafka Connect | MSK Connect or Confluent's managed Postgres CDC connector | Same connector config; secrets from Secrets Manager instead of the env config provider. |
| Flink SQL on a session cluster | Amazon Managed Service for Apache Flink | The same SQL packaged as an application with the Kafka connector and the Median UDAF jar; checkpoints and savepoints to S3; HA is managed. |
| Postgres case management | RDS / Aurora PostgreSQL | pgcrypto, triggers and roles port unchanged. The tokenisation key moves to KMS/CloudHSM (or HashiCorp Vault transit) and the vault to a separate, audited service. The audit chain head is anchored periodically to S3 Object Lock. |
| Redpanda Connect -> Parquet -> DuckDB | Snowpipe Streaming (Snowflake Kafka connector) into raw tables, or Iceberg on S3 | Bronze keeps the same shape (verbatim value + topic/partition/offset). dbt models port to dbt-snowflake: JSON access `j ->> 'x'` becomes `j:x::string`; `qualify` and window functions carry over. |
| Airflow standalone | MWAA | The DAG is unchanged; dbt runs via a container task or Cosmos instead of a venv; `dq_runs` / `dq_incidents` stay in Postgres or move to Snowflake. |
| Prometheus + Grafana | Amazon Managed Prometheus + Managed Grafana | Same queries; add alerting on p95 latency, consumer lag and DQ gate blocks. |

What does not change is the shape of the system: contracts at the producer, CDC with tokenisation at the boundary,
event-time enrichment, deterministic alert ids with idempotent sinks, a DQ gate in front of publish, and an audit
trail that is tamper-evident.
