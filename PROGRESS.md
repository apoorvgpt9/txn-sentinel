# PROGRESS

## Status
M0 DONE (commit f8158a6, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46247037892, LOC 17) | M1 DONE (commit eef325c; CI green from run 46249852435 onward, LOC 410) | M2 DONE (commit 44c9cb5, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46249852435) | M3 DONE (commit a2b0860, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46250400553, LOC 1090) | M4 DONE (commit d452758, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46252122179, LOC 1455) | M5 DONE (commit 76d5d0f, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46252715330, LOC 1459) | M6 DONE (commit f9ee7c1, CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46255103872 incl. `make demo` job, LOC 1740) | S1 lineage DONE | S2 schema evolution DONE | S3 rules-as-data + backtest DONE (stretch commits c5b753d, 76eb7c8, bd11c91; CI run https://github.com/apoorvgpt9/txn-sentinel/actions/runs/46257543672, LOC 1998)

## Decisions
- 2026-11-29 09:15 Docker daemon is not running in the cloud VM by default; started `dockerd` manually. `docker.redpanda.com`
  is blocked by the sandbox proxy, so Redpanda images come from Docker Hub (`redpandadata/*`). — environment only.

- 2026-11-29 09:25 Contract format = JSON Schema in Redpanda Schema Registry (subject txns.raw-value, BACKWARD); producer
  validates every record and exits on violation; payload stays plain JSON so Flink's built-in json format reads it (ADR-010).
- 2026-11-29 09:30 Volume model: 3,000 accounts at 50 TPS is ~1 txn/min/account, which would trip R1 for nearly every
  account. Every 20th account is a business CURRENT account carrying 95% of volume; R1-R4 are retail (SAVINGS) scenarios.
  Retail accounts then see ~1 txn / 20 min (ADR-009).
- 2026-11-29 09:40 SPEC tension: "late (> 2 min) to txns.late" vs "p95 alert latency < 10 s". Event-time operators
  (temporal join, MATCH_RECOGNIZE, OVER) only emit once the watermark passes, so a 2-min watermark => >= 2-min latency.
  Decision: watermark bound 5 s; every event behind the watermark goes to txns.late with late_by_s (a superset of the
  spec's > 2 min events, nothing dropped silently). Measured alert latency ~5.5 s (ADR-011).
- 2026-11-29 09:45 Flink 1.20 has no MEDIAN/PERCENTILE; R4 uses a 40-line Java UDAF (retractable, for the 30-day RANGE
  OVER window) compiled in the Flink image build. Not counted in the Python+SQL budget; noted for honesty.
- 2026-11-29 09:50 Alerts sink: Flink -> alerts.v1 at-least-once (EOS transactions would add up to a checkpoint
  interval of latency); alert_id = sha256(rule|version|evidence) and Postgres PK + ON CONFLICT DO NOTHING (ADR-008).
- 2026-11-29 10:00 CI builds use compose "bake" which demands entitlements for network=host / secret files; proxy-only
  build settings moved to docker-compose.proxy.yml, applied by the Makefile only when HTTPS_PROXY is set.
- 2026-11-29 10:10 Tokenisation at the CDC boundary: trigger on core.customers writes HMAC tokens + vault row; Debezium
  column.exclude.list drops full_name/phone, so raw PII never reaches Redpanda or the lake (ADR-006).
- 2026-11-29 10:10 API authorisation is done by Postgres: API login is NOINHERIT and does SET ROLE per request; column
  grants + workflow trigger + CHECK enforce maker != checker (lead1 holds both roles to prove it).
- 2026-11-29 10:20 Bronze layout: Redpanda Connect lands every topic verbatim (value + topic/partition/offset) as Parquet
  under /lake/landing; the DAG's `land` step seals files idle for 10 s into /lake/raw by atomic rename, so dbt never
  reads a half-written file and each run processes a well-defined file set. Staging dedupes redeliveries by Kafka
  coordinates, never by business key, so the unique(txn_id) test still catches producer duplicates.
- 2026-11-29 10:20 SCD2: dbt snapshots (snap_customers check-strategy, snap_kyc_tier timestamp-strategy) record what the
  warehouse observed per run; dim_customer_risk_360 uses the complete core.kyc_history change log instead, because
  snapshots cannot reconstruct changes that happened before the first batch run (ADR-004).
- 2026-11-29 10:25 DQ gate = dbt build artifacts (run_results.json + source freshness) -> governance.dq_runs /
  dq_incidents in Postgres; exit 99 marks the gate task skipped so publish never runs. Publish swaps marts into
  marts_published in one DuckDB transaction and exports Parquet.
- 2026-11-29 10:25 dbt-duckdb lives in its own venv inside the Airflow image (no dependency fights with Airflow).
- 2026-11-29 10:45 Bug found by running `make e2e` after `make demo`: an image rebuild restarted the generator with the
  fixed compose seed (42), replaying 4,040 identical txn ids; the DQ gate correctly blocked publish. Fix: no seed =>
  fresh random seed per start (logged); `--seed`/GEN_SEED still gives a fully deterministic sequence.
- 2026-11-29 10:35 Observability: latency = alert-sink histogram (commit time - last evidence event time), p95 via
  histogram_quantile over 10 m. Late-event rate and consumer lag come straight from Redpanda's public metrics
  (records_produced per topic; max_offset - committed_offset; v24.2 has no consumer_lag metric). DQ pass rate and
  case ageing are Grafana Postgres panels (read-only grafana_ro login) instead of extra exporter code.
  Measured locally: p50 5.6 s, p95 6.5 s at 50.1 TPS over 10 min (n=10 alerts).
- 2026-11-29 10:35 Generator starts only after the Flink job is submitted, so latency never includes a start-up backlog.
- 2026-11-29 11:00 Failure drills run by hand and written up in docs/DESIGN.md: TaskManager kill (restored from
  checkpoint in ~20 s, 2 duplicate alerts absorbed) and two 30 s broker outages (everything resumed, no restarts).
- 2026-11-29 11:00 Airflow container was OOM-killed at 1.5 GB (DuckDB sizes its memory to the host). Fixed with
  DuckDB memory_limit 512MB, one webserver worker, Airflow mem_limit 2 GB; Redpanda/Connect/TaskManager trimmed so the
  total stays under 10 GB (now 9,976 MiB including Marquez).
- 2026-11-29 11:05 ADRs and INTERVIEW.md drafted by subagents from the code, then reviewed and corrected against
  docker-compose.yml (memory figures) and the actual fault-drill procedure.
- 2026-11-29 11:10 Stretch S1: OpenLineage via dbt-ol (per-model dataset lineage) + Airflow provider -> Marquez 0.51.1
  in the batch profile, sharing the platform Postgres (own database). Stretch S2: `make schema-demo` + contract
  candidates; Redpanda 24.2 does enforce JSON Schema BACKWARD compatibility (verified: TYPE_CHANGED -> 409).
- 2026-11-29 11:25 Stretch S3: rule parameters as immutable, audited rows in governance.rule_versions (v1 active =
  what detection.sql deploys; v2 candidates). `make backtest` re-implements R1-R4 semantics in Python over bronze
  Parquet (skip-past-last-row, strict WITHIN, R4 OVER windows) and reproduces 100% of the stream's alert ids for the
  active versions; a drift test fails if detection.sql and the active versions disagree. Flink SQL is not generated
  from the registry yet (promotion = edit + redeploy).

## Known issues
- Poison messages on txns.raw (non-JSON) are skipped by Flink's json format (ignore-parse-errors) without a DLQ;
  producers enforce the contract, so this only matters for rogue producers. A malformed alert crash-loops the sink.
- Events 5 s - 2 min late are routed to txns.late but not scored by R1-R4 and not re-scored in batch (ADR-011).
- No JobManager HA; a resubmitted job starts from committed offsets with empty state (may miss or double-cover
  patterns that straddle the restart).
- The M5 latency histogram also contains the M3 test's synthetic alerts (latency set to ~5 s). The demo numbers
  (p50 5.5 s, p95 6.0 s) come from Flink-produced alerts only. Samples are small (~10-15 alerts per 10 min).
- Business CURRENT accounts are not covered by any rule; recall is computed only by the backtest.
- Flink SQL is hand-written from the rule registry (drift-tested, not generated).

## Time log
- 2026-11-29 09:10 session start, read SPEC/AGENTS, environment checks, image pulls.
- 09:22 M0 green. 09:30 M1 code done. 09:52 M2 Flink job green locally; 09:59 CI green (M1+M2). 10:15 M3 green locally.
- 10:30 M4 CI green. 10:38 M5 CI green. 10:40-11:00 make demo, ADRs (subagent), README/DESIGN, fault drills,
  INTERVIEW (subagent), OOM fix. 11:00 M6 CI green (incl. demo job). 11:10-11:30 stretch S1-S3, event-time proof.

## FINAL SUMMARY
All milestones M0-M6 are DONE with green CI on the pushed commits, and all three stretch items are done.
Total hand-written Python + SQL: 1,998 non-blank lines (`scripts/loc.sh`, budget 5,000; tests excluded), plus a
40-line Java UDAF. Compose memory limits sum to 9,976 MiB.

What works (each backed by a test or the demo, all green in CI on every push):
- `make demo` from an empty state, 9/9 PASS in ~2.5 min locally and in CI: streaming at 50 TPS; one alert per
  hand-crafted pattern and none for a benign near-threshold sequence; KYC joined as of event time (a txn timed before
  an upgrade but arriving after it gets the old tier); late events routed to txns.late; maker-checker enforced by
  Postgres; analyst cannot detokenise; hash-chained audit log verifies in SQL and Python; Airflow DAG builds dbt
  marts behind a DQ gate and publishes; p95 alert latency 6.0 s (< 10 s SLO).
- `make e2e`: 24 tests (19 for M0-M5 acceptance, 5 for stretch) incl. audit tampering detection, alert replay
  idempotency, corrupted landed batch blocked from publish, Prometheus/Grafana signals, OpenLineage in Marquez,
  registry-enforced schema evolution, rule registry immutability + drift test, backtest reproducing 100% of the
  stream's alert ids for the active rule versions.
- Docs: README (pitch, Mermaid diagram, quick start, measured numbers, honest limitations), 12 ADRs linked to code,
  DESIGN.md (tested fault drills, 10k TPS scaling, labelled AWS cost estimate, migration path), INTERVIEW.md
  (25 questions, 5 "what would you do differently").

What does not / deviations (all recorded above and in ADRs):
- Watermark bound is 5 s, not the SPEC's 2 min, because a 2-min bound makes the 10 s latency SLO impossible; late
  events are routed, not scored (ADR-011).
- R1-R4 cover retail accounts only; business accounts carry 95% of volume to keep per-account rates realistic (ADR-009).
- Single-node, dev-grade HA everywhere (no JobManager HA, RF 1 broker, DuckDB single writer, Airflow SQLite);
  identity is an X-User header (authorisation is enforced in Postgres). No DLQs.
- Latency evidence is a small sample on one VM; fault drills were run by hand, not automated.

What I would do next:
1. Generate detection.sql from the active rule versions and deploy through savepoints (with JobManager HA), so
   promotion after a backtest is a data change, not an edit.
2. Add a slow path that re-scores txns.late (and the 5 s - 2 min band) with the same rule semantics, and DLQs for
   txns.raw parse failures and malformed alerts.
3. Replace R4's 30-day RANGE window with a per-account quantile sketch (state does not scale), and make dbt models
   incremental over Iceberg so batch cost tracks new data rather than all history.
4. Automate the fault drills (TaskManager kill, broker outage) as a CI job, and separate the latency histogram by
   alert source so test-published alerts cannot affect the SLO metric.

