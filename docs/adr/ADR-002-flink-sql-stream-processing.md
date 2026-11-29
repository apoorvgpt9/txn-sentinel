# ADR-002: Flink SQL for stream processing

## Status
Accepted

## Context
M2 needs, within a 4-hour timebox:
- enrichment as of event time (ADR-003) and watermarks with a late lane (ADR-011);
- four rules: R1 velocity (count in 10 min), R2 structuring (3 in-band amounts in 24 h), R3 geo-impossible (a
  consecutive pair more than 500 km apart within 60 min), and R4 new-payee-large (more than 5x the 30-day median);
- deterministic alerts at p95 under 10 s.

The SPEC names Quix Streams as the fallback if Flink is not green within the timebox.

## Options considered
- **Flink SQL.** Pros:
  - event time and watermarks are first-class;
  - `MATCH_RECOGNIZE` expresses R1-R3 as declarative patterns;
  - `FOR SYSTEM_TIME AS OF` joins against versioned tables built from Debezium changelogs (built-in `debezium-json`);
  - `RANGE` OVER windows cover R4, and `CURRENT_WATERMARK()` turns the late lane into a filter;
  - RocksDB state with incremental checkpoints.

  Cons:
  - JVM footprint;
  - no `MEDIAN` in 1.20;
  - a changed SQL plan generally cannot restore old state;
  - `sql-client` exits 0 on failed statements.
- **Spark Structured Streaming.** Pros: one engine for batch and stream, common in banks, strong Delta/Iceberg support.
  Cons: micro-batch by default, and no `MATCH_RECOGNIZE`, so R1-R3 become custom stateful code
  (`flatMapGroupsWithState` / `transformWithState`). There is no versioned-table temporal join either.
- **Quix Streams.** Pros: pure Python, small, easy to unit-test. Cons: rules and as-of enrichment become hand-written
  stateful Python, we own event-time correctness, and it is less proven in bank estates.

## Decision
Flink 1.20.0 with the checksum-pinned `flink-sql-connector-kafka` 3.4.0-1.20, built in
[flink.Dockerfile](../../docker/flink.Dockerfile). The pipeline is one file, [detection.sql](../../infra/flink/sql/detection.sql),
submitted as one statement set (late lane, enriched sink, alerts) by [submit.sh](../../infra/flink/submit.sh). The
script is idempotent and fails unless the job reaches RUNNING. The runtime uses RocksDB incremental state, a 10 s
checkpoint interval and parallelism 1 ([docker-compose.yml](../../docker-compose.yml)).

R4's median comes from [Median.java](../../infra/flink/udf/sentinel/Median.java), a retractable UDAF (`ListView` with
`accumulate`/`retract`) that works in the 30-day `RANGE` OVER window. It is compiled in a build stage and is outside
the Python+SQL line budget. The Quix fallback was not needed; M2 went green inside the timebox.

## Consequences
- Rules are short, reviewable SQL, and each carries a `rule_version` literal.
- Flink is the largest memory consumer: 1 GiB jobmanager and 1,800 MiB taskmanager `mem_limit`s, plus a 512 MiB
  one-shot SQL client.
- The UDAF adds a second toolchain. It keeps every 30-day amount per account and sorts them for each row, which costs
  O(n log n) per event. That is fine for retail volumes only.
- Recovery is partial. Task failures restore from the last checkpoint, but there is no JobManager HA. Losing the
  JobManager loses the job, and `submit.sh` resubmits without a restore path, so pattern state restarts empty while
  `txns.raw` resumes from committed offsets.
- One job means a change to one rule redeploys all of them.
- Event-time operators emit only after the watermark passes, which sets the latency floor (ADR-011).

## What changes at 100x scale
- Amazon Managed Service for Apache Flink, Confluent Cloud for Flink, or the Kubernetes operator with HA, with
  checkpoints and savepoints on S3 and upgrades through savepoints.
- Parallelism matched to the partition count; everything is already keyed by `account_id`.
- State hygiene: `r4_payee` keeps an unbounded count per (account, payee). It needs either a state TTL with a "first
  payee within N months" rule definition, or a payee-history versioned table fed from the lake.
- The exact median gives way to a quantile sketch, or to a per-account baseline computed in batch and temporal-joined.
- Rule families split into separate jobs, so one rule can change without invalidating the others' state.
