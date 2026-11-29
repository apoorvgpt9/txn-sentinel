# ADR-011: 5-second watermark bound, with everything behind the watermark routed to txns.late

## Status
Accepted

## Context
The SPEC contains a tension:
- M2: "late events (> 2 min) routed to `txns.late`".
- M5: p95 end-to-end alert latency under 10 s at the default TPS.

In Flink, the event-time temporal join, `MATCH_RECOGNIZE` (which sorts by rowtime) and event-time OVER windows emit a
result only after the watermark passes the event's time. With `watermark = max event time - 2 min`, every alert waits
at least two minutes, so both requirements cannot hold.

## Options considered
- **A 2-minute bound, as written.** Pros: the literal SPEC; events up to 2 minutes late are scored. Cons: at least
  120 s of alert latency, more than ten times the SLO.
- **Processing-time rules.** Pros: no watermark wait. Cons: windows depend on arrival order and backlog, replays
  disagree with the original run, and the SPEC requires event time.
- **A small bound, with everything behind the watermark routed to `txns.late`.** Pros: meets the SLO, deterministic,
  nothing dropped silently. Cons: events 5 s to 2 min late are not scored.
- **A fast path plus a slow re-evaluation path.** Pros: meets both goals. Cons: a second job, more state, and
  duplicate handling. It did not fit the M2 timebox.

## Decision
A 5 s bound, with every event behind the watermark routed to `txns.late`
([detection.sql](../../infra/flink/sql/detection.sql)):
- `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`, with a 5 s source idle-timeout.
- The late lane is `event_time < CURRENT_WATERMARK(event_time)`. It writes `txns.late` with `watermark_at` and
  `late_by_s` (seconds behind the newest event time seen). The on-time view keeps the complement.
- This is a superset of the SPEC's "> 2 min" events. The [M2 e2e test](../../tests/e2e/test_m2_detection.py) sends an
  event 3 minutes late and asserts it reaches `txns.late` with `late_by_s >= 120` and never `txns.enriched`.
- The [generator](../../src/sentinel/generator.py) emits 0.1% of normal transactions 2.5-10 minutes late. The
  [dashboard](../../infra/grafana/dashboards/txn-sentinel.json) plots the late-event rate.

Measured: p50 5.6 s and p95 6.5 s at 50.1 TPS over a 10-minute window (n=10 alerts), on a local 4 vCPU / 16 GB VM with
all compose profiles up. That is consistent with the 5 s bound being most of the latency. n=10 is a small sample.

## Consequences
- **An event 5 s to 2 min late is not scored by R1-R4**, and it does not count towards other events' patterns. That
  can cause a missed alert. We knowingly traded the SPEC's lateness tolerance for latency.
- Late events reach the lake: they stay on `txns.raw` (landed and modelled in `stg_txns_raw`), and the lander also
  writes `txns.late` to the landing zone. No batch job re-scores them today, and the DAG does not seal or model
  `txns.late`.
- Latency depends on traffic. The watermark advances only when newer events arrive, and idleness never advances it.
  In a quiet period, the last events' alerts wait for the next transaction. Steady 50 TPS hides this.
- Event time is the producer's clock. A future-dated event advances its partition's watermark and can push later
  on-time events into `txns.late`.
- The generator's fraud episodes are always on time, so `fct_rule_precision` does not see misses caused by lateness.

## What changes at 100x scale
- **Slow path, the first thing to build with more time.** A second job, or a batch re-score over the lake, runs the
  same rule SQL on `txns.raw` with a bound of minutes. Because `alert_id` is a content hash (ADR-008), alerts the fast
  path already raised collapse in the sink; only missed ones open cases. Where the slow path cuts a window
  differently, case management links alerts by overlapping evidence.
- Choose the bound from data: the `late_by_s` distribution per producer and channel. Many switches and regions will
  not look like one local generator.
- Bound `event_ts` against the broker timestamp at ingest, so one fast clock cannot advance the watermark.
- Enable Flink source watermark alignment, so one partition cannot race ahead and turn the others' events late.
