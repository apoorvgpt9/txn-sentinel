# ADR-003: Event-time temporal join to account and KYC tier

## Status
Accepted

## Context
Every rule needs three values from the account:
- `account_type`, which decides whether R1-R4 apply (retail only, ADR-009);
- the customer's KYC tier, which raises severity;
- `customer_id`, which links the alert to a case.

Each value must be what it was when the transaction happened, not when Flink processed it. Only that answer is
reproducible on replay and defensible to an auditor. KYC tiers change over time
([seed](../../infra/postgres/init/01_seed.sql) history, plus a trigger on every change). The core tables are captured
by Debezium ([core-banking.json](../../infra/debezium/core-banking.json)).

## Options considered
- **Processing-time lookup join** (JDBC into Postgres, optionally cached). Pros: simple; no CDC state in Flink. Cons:
  - replays enrich differently;
  - a late event gets today's tier;
  - every event queries core banking, or a cache adds staleness;
  - the image has no JDBC connector.
- **Regular join on the CDC changelog.** Cons: a dimension change retracts and re-emits earlier results, which does
  not fit append-only `alerts.v1`, and state on both sides is unbounded.
- **Event-time temporal join on versioned tables built from CDC.** Pros: deterministic, replay-safe, no load on the
  source DB. Cons: waits for watermarks, correctness depends on CDC latency, and Flink holds the dimension state.

## Decision
Use event-time temporal joins, in [detection.sql](../../infra/flink/sql/detection.sql):
- `accounts_cdc` and `customers_cdc` are `debezium-json` Kafka tables with primary keys. Their version time
  `changed_at` is Debezium's `source.ts_ms`, the Postgres commit time, read through the `value.source.timestamp`
  metadata. Each table has `WATERMARK FOR changed_at AS changed_at`.
- Transactions join `accounts_cdc FOR SYSTEM_TIME AS OF t.event_time`, then `customers_cdc` on that account's
  `customer_id`, at the same instant.
- Both joins are `LEFT JOIN`s. An account not in the versioned table yields `account_type` and `kyc_tier` =
  `UNKNOWN`. The transaction still goes to `txns.enriched`, but the `retail` view (`account_type = 'SAVINGS'`) keeps
  it out of R1-R4.
- `table.exec.source.idle-timeout = 5 s` lets the CDC sources, which are quiet most of the time, go idle instead of
  holding the join's watermark at the last change.
- `REPLICA IDENTITY FULL` ([00_schemas.sql](../../infra/postgres/init/00_schemas.sql)) gives `debezium-json` complete
  before-images.
- The CDC tables read from the earliest offset, so a fresh job rebuilds its versioned state.

## Consequences
- **Correctness requires CDC latency below the 5 s watermark bound (ADR-011).** If a change committed at T arrives
  after the transaction watermark has passed T, transactions at or after T were already emitted with the old version,
  and nothing retracts them. A stale tier gives the wrong severity. A new account becomes UNKNOWN and goes
  unmonitored: this fails open. The [e2e tests](../../tests/e2e/) wait for new accounts to appear on
  `cdc.accounts` before sending transactions.
- Nothing alerts on the UNKNOWN rate today, although it is the signal for that failure.
- Initial-snapshot rows are versioned at the time Debezium read them, so the tables know nothing before the
  connector's first start. That is harmless here, because the generator starts later. It does rule out historical
  backfills through this job.
- Event time comes from the switch's clock and version time from the database's clock. Skew between them shifts which
  version applies; in compose, both are the same host.

## What changes at 100x scale
- CDC gets a latency SLO, alerting on Debezium's `MilliSecondsBehindSource`, well under the watermark bound.
  Otherwise the bound, and latency with it, must grow.
- The CDC topics are compacted, so versioned state can be rebuilt from a bounded topic. Today they use the broker's
  default cleanup policy.
- Account and customer are pre-joined upstream into one keyed `account_profile` stream: one versioned table instead
  of a chained join.
- Fail closed: UNKNOWN transactions go to a hold topic and are re-joined once the account arrives, instead of skipping
  the rules.
- NTP discipline across the switch and core-banking hosts, with clock skew monitored.
