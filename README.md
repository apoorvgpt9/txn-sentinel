# txn-sentinel

A local-first, real-time **transaction-monitoring and compliance data platform** for a fictional Indian retail bank.
Synthetic UPI/card/IMPS payments stream through Redpanda; a Flink SQL job enriches each one with the account's KYC
tier *as of event time* (temporal join on Debezium CDC) and raises AML alerts for four scenarios within ~6 seconds.
Alerts become cases with a database-enforced maker-checker workflow, a hash-chained audit log and HMAC-tokenised PII.
A batch layer lands every topic as Parquet, builds dbt-duckdb staging, SCD2 snapshots and marts behind a data-quality
gate, and publishes only what passed. Everything runs with `docker compose` on a 4 vCPU / 16 GB machine; all data is
synthetic.

The design decisions are recorded as ADRs in [docs/adr](docs/adr/README.md); failure modes, scaling and the cloud
migration path are in [docs/DESIGN.md](docs/DESIGN.md); [docs/INTERVIEW.md](docs/INTERVIEW.md) has 25 questions about
this system with answers linked to the code.

## Architecture

```mermaid
flowchart LR
  gen["txn-generator<br/>(JSON Schema contract)"] -->|txns.raw| rp[("Redpanda<br/>+ Schema Registry")]
  core[("Postgres: core banking<br/>customers, accounts, kyc_history")] -->|"Debezium CDC<br/>(tokens only, no raw PII)"| rp
  rp --> flink["Flink SQL job<br/>KYC temporal join as of event time<br/>R1-R4 rules, late lane"]
  flink -->|"alerts.v1, txns.enriched, txns.late"| rp
  rp -->|alerts.v1| sink["alert-sink<br/>(idempotent)"]
  sink --> cm[("Postgres: case_mgmt<br/>maker-checker, audit chain, PII vault")]
  api["FastAPI case API<br/>+ HTML page"] --> cm
  cm -->|cdc.cases| rp
  rp --> lander["Redpanda Connect<br/>-> Parquet landing"]
  lander --> lake[("lake volume<br/>landing -> raw (bronze)")]
  airflow["Airflow DAG<br/>land -> dbt build -> DQ gate -> publish"] --> lake
  airflow --> duck[("DuckDB<br/>staging, snapshots, marts,<br/>marts_published")]
  airflow -->|dq_runs, dq_incidents| cm
  prom["Prometheus"] -.->|scrapes| rp & flink & sink & gen & api & lander
  grafana["Grafana"] -.-> prom & cm
```

| Layer | What runs | Code |
|---|---|---|
| Sources | Postgres core-banking seed (2,000 customers, 3,000 accounts, KYC history); payment generator with labelled fraud episodes | [infra/postgres/init](infra/postgres/init), [generator.py](src/sentinel/generator.py) |
| Contract + CDC | JSON Schema `txns.raw-value` (BACKWARD) enforced by the producer; Debezium for customers, accounts, kyc_history, cases | [contracts](contracts/txns.raw.schema.json), [core-banking.json](infra/debezium/core-banking.json), [bootstrap.py](src/sentinel/bootstrap.py) |
| Streaming | One Flink SQL job: late lane, event-time temporal joins, R1 velocity, R2 structuring, R3 geo-impossible, R4 new-payee-large | [detection.sql](infra/flink/sql/detection.sql), [Median.java](infra/flink/udf/sentinel/Median.java) |
| Case mgmt + governance | Alerts -> cases, maker-checker trigger, hash-chained audit log, tokenisation + vault, role-scoped access, API | [governance.sql](infra/postgres/init/sql/governance.sql), [alert_sink.py](src/sentinel/alert_sink.py), [api.py](src/sentinel/api.py) |
| Batch | Parquet landing, dbt staging / snapshots / marts with contracts and tests, Airflow DAG with DQ gate | [lander.yaml](infra/connect/lander.yaml), [dbt](dbt), [sentinel_batch.py](airflow/dags/sentinel_batch.py), [batch.py](src/sentinel/batch.py) |
| Observability | Prometheus scraping Redpanda, Flink, generator, sink, API, lander; provisioned Grafana dashboard | [prometheus.yml](infra/prometheus/prometheus.yml), [dashboard](infra/grafana/dashboards/txn-sentinel.json) |

## Quick start

Prerequisites: Docker with Compose v2, GNU make, [uv](https://docs.astral.sh/uv/), ~10 GB of free RAM, 4 vCPUs.

```bash
make demo
```

`make demo` tears down any previous state, builds the images, starts every profile, runs the scenario below and prints
a PASS/FAIL summary (about 2-3 minutes after images are built; exit code 1 on any failure). Other targets:

```bash
make up          # start everything (or: make up PROFILES=core,stream)
make e2e         # 24 end-to-end tests against the running stack (brings it up if needed)
make test lint   # unit tests and ruff, no Docker needed
make schema-demo # contract evolution: compatible v2 accepted, breaking change refused by the registry
make backtest    # replay the last day of bronze through every rule version, compare precision / recall
make loc         # hand-written Python + SQL line count against the 5,000-line budget
make down        # stop and delete all volumes
```

| UI / API | URL |
|---|---|
| Grafana dashboard (anonymous viewer) | http://localhost:13000 |
| Case-management page / API | http://localhost:18000/?user=analyst1 |
| Flink UI | http://localhost:18082 |
| Airflow (user `admin`, password printed in the container log) | http://localhost:18080 |
| Prometheus | http://localhost:19090 |
| Marquez lineage UI / API | http://localhost:13001, http://localhost:15000 |

Compose profiles: `core` (Redpanda, Postgres, Debezium, bootstrap, alert-sink, API), `stream` (Flink, generator),
`batch` (lander, Airflow, Marquez), `obs` (Prometheus, Grafana). Every service has a `mem_limit`; they sum to 9,976 MiB, and a
unit test keeps it under 10 GB.

## What the demo proves

1. The platform is up and the generator streams at the default 50 TPS.
2. One hand-crafted instance of each pattern produces exactly one alert each; a benign sequence produces none.
3. The KYC tier is joined **as of event time, not arrival time**: the customer is upgraded MIN -> FULL; a transaction
   that happened 1 s before the upgrade but arrives after it is enriched as MIN, the next one as FULL (a
   processing-time join would say FULL for both), and alert severity follows (HIGH before, MEDIUM after).
4. An event three minutes behind event time is routed to `txns.late`, not dropped.
5. Maker-checker: `lead1` proposes a disposition, `lead1` cannot approve it (HTTP 409 from a DB trigger), `approver1` can.
6. PII: the analyst gets 403 on detokenisation, the investigator gets the name, and the call is audited.
7. The audit log's hash chain verifies, in SQL and in an independent Python re-computation.
8. The Airflow DAG lands, builds and tests the dbt project, passes the DQ gate and publishes the marts; rule precision
   is printed.
9. Alert latency p95 (event time -> alert committed in case management) is under the 10 s SLO.

The e2e suite ([tests/e2e](tests/e2e)) proves the rest, including tampering one audit row, replaying an alert, and a
deliberately corrupted landed batch that the DQ gate blocks from publishing.

## Stretch items

- **Lineage (OpenLineage -> Marquez).** The dbt task runs through `dbt-ol`, which emits one OpenLineage event per
  model with its input and output datasets; Airflow's OpenLineage provider emits task events. After a DAG run, Marquez
  shows `fct_rule_precision` tracing back through staging to the bronze topics
  ([test_s1_lineage.py](tests/e2e/test_s1_lineage.py)).
- **Schema evolution.** `make schema-demo` asks the registry about two candidates in
  [contracts/evolution](contracts/evolution): a v2 adding an optional `merchant_category` is compatible and registered;
  changing `amount` to a string is refused with HTTP 409. A v2 event then flows through the unchanged Flink job
  ([test_s2_schema_evolution.py](tests/e2e/test_s2_schema_evolution.py)).
- **Rules as data + backtest.** Rule parameters are versioned rows in `governance.rule_versions` (immutable, one active
  version per rule, audited). `make backtest` replays the last day of bronze Parquet through every version and prints
  alerts, precision and recall per version; for the active versions it reproduces the stream's own alert ids
  (a check that batch and streaming semantics agree). An e2e test fails if `detection.sql` drifts from the active
  versions ([backtest.py](src/sentinel/backtest.py), [test_s3_rules_backtest.py](tests/e2e/test_s3_rules_backtest.py)).

## Measured on the build machine

All numbers come from a single local 4 vCPU / 16 GB VM with all profiles up; they are not benchmarks.

| What | Result |
|---|---|
| Alert latency, last evidence event -> case row, `make demo` (every alert through Flink) | p50 5.5 s, p95 6.0 s at 50 TPS (small sample, ~10 alerts) |
| `make demo` from empty state (images cached) | 9/9 PASS in 2 min 15 s |
| `make e2e` | 24 tests in about 4-5 minutes |
| Kill the Flink TaskManager | job restored from the latest checkpoint and RUNNING again ~20 s later; 2 re-emitted alerts absorbed by the idempotent sink |
| Stop Redpanda for 30 s | generator, Flink job, alert sink and lander all recovered without intervention |
| Hand-written Python + SQL | 1,740 non-blank lines (`make loc`; budget 5,000) |

![Grafana dashboard](docs/grafana-dashboard.png)

## Honest limitations

- **Watermark is 5 s, not 2 min.** A 2-minute event-time bound would make every alert wait 2 minutes. Events more than
  5 s late go to `txns.late` (never silently dropped) but are not scored by the rules, and no batch job re-scores
  them yet ([ADR-011](docs/adr/ADR-011-watermark-bound.md)).
- **R4 needs a Java UDAF.** Flink 1.20 has no median aggregate, so [Median.java](infra/flink/udf/sentinel/Median.java)
  (40 lines, compiled in the image build) sits outside the Python/SQL line budget.
- **Business accounts are not monitored.** To keep 50 TPS realistic for 3,000 accounts, 95% of traffic comes from
  business CURRENT accounts and R1-R4 are retail-only scenarios ([ADR-009](docs/adr/ADR-009-synthetic-volume-model.md)).
- **Recall only in the backtest.** Fraud episodes carry no ids; the backtest reconstructs them from labels and timing,
  the precision mart does not report recall.
- **Single-node everything.** No Flink JobManager HA; `make up` resubmits the job without a savepoint if the JobManager
  is lost, and a stateless restart can produce overlapping alerts with different ids. DuckDB is single-writer.
  Airflow standalone uses SQLite.
- **Poison messages.** Non-JSON records on `txns.raw` are skipped by Flink's JSON format without a DLQ; the producer
  enforces the contract. The alert sink has no DLQ either: a malformed alert stops it until fixed.
- **Identity is a header.** The API trusts `X-User` (no auth provider is a SPEC non-goal); authorisation itself is
  enforced in Postgres with `SET ROLE`, column grants and triggers.
- **Tokenisation key in the database.** Dev-only key from `.env.example`; production would use a KMS/HSM
  ([ADR-006](docs/adr/ADR-006-pii-tokenisation-at-cdc.md)).

## Repository map

```
contracts/            data contract for txns.raw (JSON Schema)
src/sentinel/         generator, bootstrap, alert sink, API, governance helpers, batch steps, demo
infra/                postgres init SQL, Debezium connector, Flink SQL + UDAF, Redpanda Connect, Prometheus, Grafana
dbt/                  staging models, snapshots, marts with contracts, custom point-in-time test
airflow/dags/         land -> dbt build -> DQ gate -> publish
docker/               Dockerfiles (app, Flink, Airflow)
tests/unit, tests/e2e pure-logic tests and compose-based end-to-end tests
docs/                 ADRs, DESIGN.md, INTERVIEW.md
```

Building behind a TLS-inspecting HTTPS proxy: when `HTTPS_PROXY` is set, the Makefile adds
[docker-compose.proxy.yml](docker-compose.proxy.yml), which passes the proxy and the CA bundle named by
`SSL_CERT_FILE` to image builds.
