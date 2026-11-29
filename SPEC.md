# txn-sentinel — SPEC

A local-first, real-time **transaction-monitoring and compliance data platform** for a fictional Indian retail bank.
Streaming UPI/card transactions are enriched, risk-scored and turned into AML alerts within seconds, while a batch
layer builds governed marts with data contracts, data-quality gates, lineage and an audit trail.

It is a portfolio project for Principal / Senior Data Engineer interviews at BFSI firms. Every design choice must be
defensible in a system-design round, so **ADRs matter as much as code**.

---

## 1. Hard constraints

| # | Constraint |
|---|---|
| C1 | `make up` brings the whole platform up with Docker Compose on a 4 vCPU / 16 GB machine (the build runs in exactly such a VM). Give every service a `mem_limit`; total container memory ≤ 10 GB. Use compose **profiles** (`core`, `stream`, `batch`, `obs`) so each milestone's e2e starts only what it needs. No cloud account, no paid service, no API keys. |
| C2 | `make demo` runs an end-to-end scenario from an empty state and prints a pass/fail summary. |
| C3 | GitHub Actions runs lint + unit tests AND `make e2e` (compose-based) on **every push to every branch** (the build agent pushes to its own `claude/...` branch, never to `main`). A milestone is done only when CI is green on the pushed commit. |
| C4 | **Lean.** Hand-written Python + SQL ≤ 5,000 lines total (excluding tests, generated files and dbt `target/`). At most 5 Markdown files at repo root: `README.md`, `SPEC.md`, `AGENTS.md`, `CLAUDE.md`, `PROGRESS.md`. `docs/agent/` holds the human-written agent prompts; leave it alone. Everything else lives in `docs/`. |
| C5 | All data is synthetic. No real names, PANs, Aadhaar numbers, card numbers or phone numbers; generated identifiers must be obviously fake (e.g. `CUST-000123`, card `4000-00XX-XXXX-1234`). |
| C6 | Python 3.11, `uv` for dependencies, `ruff` + `pytest`. Pin every image tag and package version. Prefer images on Docker Hub or ghcr.io; Debezium from `quay.io` is allowed. MinIO no longer publishes free images reliably — default to a local volume for the Parquet landing zone. |

## 2. Architecture (target)

```
 txn-generator (Python) ──► Redpanda topic  txns.raw        (Avro/JSON-Schema in Redpanda Schema Registry)
 Postgres (core banking: customers, accounts, kyc_history)
        └─ Debezium CDC ──► Redpanda topics cdc.customers, cdc.accounts
                                   │
                    Stream processor (Flink SQL)  ── enrich txn with account + KYC tier (temporal join)
                                   │               ── rules: velocity, structuring, geo-impossible, new-payee-large
                                   ├──► topic alerts.v1 ──► Postgres case_mgmt.alerts (maker-checker workflow)
                                   └──► topic txns.enriched
 Redpanda Connect ──► Parquet landing on MinIO (s3://lake/raw/...)  (or local volume)
 dbt-duckdb ──► staging → SCD2 snapshots (customers, kyc) → marts (alert_sla, rule_precision, customer_risk_360)
 Airflow (standalone) ── orchestrates batch: land → dbt build → DQ gate → publish
 Data quality: dbt tests + contract checks; failing gate blocks publish and writes to dq_incidents
 Observability: Prometheus + Grafana — consumer lag, end-to-end alert latency, freshness, DQ pass rate
 Governance: PII tokenisation at ingest, role-based views (analyst vs investigator), audit log of every case action
```

## 3. Milestones

Work strictly in order. Each milestone ends with: tests green locally, CI green, `PROGRESS.md` updated, one commit
(or a small set) whose message starts with `M<n>:`. **Timebox:** if a milestone is not green after ~3 hours of
effort, apply the fallback listed, write an ADR explaining the switch, and move on.

### M0 — Skeleton & CI (target: 1 h)
- Repo layout, `Makefile` (`up`, `down`, `test`, `e2e`, `demo`, `lint`), `docker-compose.yml` with Redpanda + Postgres only.
- CI workflow: lint + unit tests. A `make e2e` job that brings compose up and runs a smoke test.
- **Accept:** CI green; `make up && make e2e` passes with a smoke test that produces/consumes one message.

### M1 — Sources (target: 2 h)
- Postgres core-banking schema + seed (2,000 customers, 3,000 accounts, KYC tier history with changes over time).
- `txn-generator`: configurable TPS (default 50), deterministic with `--seed`, injects labelled fraud patterns at a
  known rate (`is_injected_fraud`, `injected_pattern` fields — used ONLY for evaluation, never by the rules).
- Data contract for `txns.raw` registered in Schema Registry; generator fails fast on contract violation.
- Debezium CDC for `customers`, `accounts`, `kyc_history`.
- **Accept:** e2e test asserts N generated txns arrive on `txns.raw`, and an UPDATE to a customer's KYC tier appears on the CDC topic.

### M2 — Streaming detection (target: 4 h)
- Flink SQL jobs (submitted via SQL client / gateway in compose):
  - temporal join of txns to the account's KYC tier **as of event time** (not processing time),
  - event-time windows with watermarks; late events (> 2 min) routed to `txns.late`, not dropped silently,
  - rules: R1 velocity (> 5 txns / 10 min per account), R2 structuring (≥ 3 txns in ₹45,000–49,999 within 24 h),
    R3 geo-impossible (two cities > 500 km apart within 60 min), R4 large first payment to a new payee (> 5× account's 30-day median).
- Alerts carry `rule_id`, `rule_version`, evidence (the txn ids), and `detected_at`; idempotent key so replays don't duplicate.
- **Fallback:** if Flink is not green within the timebox, implement the same rules with Quix Streams (pure Python) and record ADR-00X.
- **Accept:** e2e test injects one hand-crafted instance of each pattern and asserts exactly one alert per pattern, and zero alerts for a hand-crafted benign sequence; a late-event test asserts the event lands in `txns.late`.

### M3 — Case management & governance (target: 3 h)
- `case_mgmt` schema: alerts → cases, with a **maker-checker** workflow (investigator proposes disposition; a different
  user with `approver` role closes it). DB constraints/trigger enforce maker ≠ checker.
- Append-only `audit_log` (hash-chained rows so tampering is detectable; a `verify_audit_chain` check).
- PII: customer name/phone tokenised at ingest (deterministic HMAC with a local dev key from `.env.example`);
  `investigator` role can detokenise via a function; `analyst` role sees tokens only.
- Small FastAPI service: list open alerts, propose/approve disposition. No front-end framework; one server-rendered HTML page is enough.
- **Accept:** tests prove maker = checker is rejected, analyst cannot detokenise, tampering one audit row fails verification.

### M4 — Batch layer (target: 4 h)
- Land `txns.enriched`, `alerts.v1`, CDC topics to Parquet (Redpanda Connect).
- dbt-duckdb project: staging models; **SCD2 snapshots** of customers and KYC tier; marts:
  - `fct_alert_sla` (time from detection → disposition, SLA breach flag by severity),
  - `fct_rule_precision` (per rule/version: alerts, confirmed-fraud dispositions, precision against `is_injected_fraud`),
  - `dim_customer_risk_360` (point-in-time correct as of any date).
- Contracts + tests: unique/not_null/relationships, accepted values, freshness, plus one custom test for point-in-time correctness.
- Airflow (standalone, single container) DAG: land → dbt build → DQ gate → publish (copy to `marts_published`). Failed gate writes `dq_incidents` and does not publish.
- **Accept:** e2e runs the DAG once; asserts marts exist, precision for each rule is computed, and a deliberately corrupted batch (fixture) blocks publish.

### M5 — Observability (target: 2 h)
- Prometheus scraping Redpanda, Flink, the generator and the API; Grafana dashboard provisioned as code:
  consumer lag, p50/p95 end-to-end alert latency (txn event time → alert), late-event rate, DQ pass rate, open cases by age.
- **Accept:** e2e test queries Prometheus and asserts the latency metric exists and p95 < 10 s at default TPS.

### M6 — Docs & interview defense (target: 3 h)
- `README.md`: one-paragraph pitch, architecture diagram (Mermaid), quick start, what the demo proves, honest limitations.
- `docs/adr/`: one ADR per significant choice (at minimum: Redpanda vs Kafka, Flink vs Spark Structured Streaming vs Quix,
  event-time temporal join, DuckDB vs Iceberg/Snowflake for the batch layer, Airflow vs Dagster, tokenisation approach,
  hash-chained audit log, exactly-once vs idempotent sinks). Each ADR: context, options, decision, consequences, what changes at 100× scale.
- `docs/DESIGN.md`: failure modes and recovery (broker down, Flink restart from checkpoint, poison message, schema change, replay), scaling to 10,000 TPS, rough cloud cost on AWS (labelled *estimate*), and the production migration path (MSK/Confluent, Managed Flink, Snowflake + Snowpipe Streaming, MWAA).
- `docs/INTERVIEW.md`: 25 questions an interviewer would ask about this system, each with a 3–5 sentence answer grounded in this repo's actual code (link files). Include 5 "what would you do differently" questions.
- **Accept:** `make demo` passes from a clean clone; every ADR links to the code it describes; no TODO/TBD left anywhere.

### Stretch (only if M0–M6 are green and time remains)
- OpenLineage events from dbt + Airflow into Marquez.
- Schema evolution demo: add a field to `txns.raw` with backward compatibility; show an incompatible change being rejected.
- Rule config as data (rules table + versioning) with a backtest command that replays a day of Parquet through rule versions and compares precision.

## 4. Non-goals
- No ML model. Rules only (an ADR may explain why rules come first in AML).
- No front-end framework, no auth provider, no Kubernetes, no Terraform.
- No polishing for a grader: no badges farm, no tooling added only to look thorough.
