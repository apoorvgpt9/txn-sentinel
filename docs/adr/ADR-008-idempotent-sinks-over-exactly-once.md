# ADR-008: Idempotent sinks instead of end-to-end exactly-once

## Status
Accepted

## Context
Three hops can produce duplicates:
- Flink to `alerts.v1`, when the job re-emits after restoring from a checkpoint;
- `alerts.v1` to Postgres, if the sink crashes between the DB commit and the offset commit;
- topics to the lake, when the lander redelivers.

The SPEC asks for an idempotent alert key "so replays don't duplicate", and p95 alert latency under 10 s.

## Options considered
- **Exactly-once end to end** (Flink's two-phase-commit Kafka sink, `read_committed` consumers). Cons: output becomes
  visible only at checkpoint commit, adding up to the 10 s checkpoint interval to every alert. It also stops at Kafka;
  the Postgres hop still needs its own guarantee.
- **At-least-once, deterministic ids, idempotent writes.** Pros: no latency penalty; duplicates collapse at each sink.
  Cons: correctness rests on the ids really being deterministic, and the intermediate topics carry duplicates.
- **Consumer offsets stored in Postgres in the alert transaction.** Pros: effectively-once without relying on the
  primary key. Cons: more code, and no help against upstream re-emission, which arrives at new offsets.

## Decision
At-least-once on every hop, with deterministic ids and idempotent writes:
- **Flink alerts sink.** It uses the Kafka connector's default at-least-once delivery
  ([detection.sql](../../infra/flink/sql/detection.sql)). `alert_id = SHA256(rule_id|rule_version|evidence txn ids)`.
  `detected_at` is deliberately left out of the id.
- **Alert sink** ([alert_sink.py](../../src/sentinel/alert_sink.py)). Auto-commit is off. The sink inserts each batch
  of up to 200 alerts in one Postgres transaction with `ON CONFLICT (alert_id) DO NOTHING`. It commits Kafka offsets
  synchronously, and only after the DB commit. The trigger that opens a case fires only for rows actually inserted.
  Duplicates are counted in `alerts_duplicate_total`.
- **Lake lander** ([lander.yaml](../../infra/connect/lander.yaml)). At-least-once; a failed write is retried, never
  dropped. Staging dedupes `txns.raw` on (partition, offset) ([stg_txns_raw](../../dbt/models/staging/stg_txns_raw.sql))
  and alerts on `alert_id`.
- **Generator.** An idempotent producer, so broker retries do not duplicate transactions.

## Consequences
- Measured alert latency, p50 5.6 s and p95 6.5 s, has no checkpoint wait in it. It was measured at 50.1 TPS over
  10 minutes with n=10 alerts, on a local 4 vCPU / 16 GB VM with all profiles up. Under exactly-once, readers would wait
  for the next checkpoint: up to 10 s more, about 5 s on average (estimate). That would push p95 past the SLO.
- The [e2e test](../../tests/e2e/test_m3_case_mgmt.py) publishes one alert three times and gets one alert and one case.
  The first write wins, so a replay keeps the original `detected_at`.
- Content-hash idempotency collapses only re-emissions of *the same match*.
  - A job restarted without its state (ADR-002) can cut windows differently and emit an overlapping alert under a
    different id.
  - The stream does not dedupe `txn_id`, so an upstream duplicate counts twice towards R1.
- A malformed message on `alerts.v1` makes the sink crash-loop on that offset, because there is no DLQ. The stall shows
  as consumer lag. We accept this because only Flink writes to the topic.
- The lake dedupes by coordinates, not `txn_id`. A producer that re-sends a `txn_id`, for example the generator
  restarted with the same seed, is caught by `unique(txn_id)` and blocks publish. That is intended.

## What changes at 100x scale
- The latency path stays at-least-once with content ids. `alerts.v1` gets more partitions and several sink
  consumers.
- The lake moves to exactly-once commits, where latency does not matter: an Iceberg sink committing on checkpoint, which
  retires the coordinate dedup.
- A `txn_id` dedup in the stream (`ROW_NUMBER` with a state TTL) runs before the rules.
- Case management links alerts with overlapping evidence into one case, absorbing the different-window duplicates that
  content hashes cannot.
