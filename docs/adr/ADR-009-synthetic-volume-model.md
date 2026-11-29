# ADR-009: Synthetic volume model (business accounts carry the load, rules are retail)

## Status
Accepted

## Context
The SPEC fixes 2,000 customers, 3,000 accounts, a default of 50 TPS, and R1 at "more than 5 transactions in 10
minutes per account". Spread uniformly, that is 50 x 60 / 3,000 = 1 transaction per minute per account, or about 10
per 10-minute window. R1 would fire on almost every account, alerts would mean nothing, and the precision mart would
measure noise.

## Options considered
- **Uniform load across all accounts.** Cons: R1 fires everywhere, as above.
- **Lower the TPS until retail volumes look realistic.** Cons: breaks the SPEC default, which is also where the latency
  SLO is measured.
- **Raise R1's threshold.** Cons: changes a specified rule, and 5 in 10 minutes is a sensible *retail* threshold.
- **Segment the population.** Business current accounts carry most of the volume, retail savings accounts get
  realistic volume, and R1-R4 are retail scenarios. Pros: segment-specific scenarios and thresholds are standard AML
  practice, and every number in the SPEC still holds. Cons: one segment goes unmonitored.

## Decision
Segment the population:
- The [seed](../../infra/postgres/init/01_seed.sql) makes every 20th account a `CURRENT` (business) account: 150
  `CURRENT` and 2,850 `SAVINGS`.
- The [generator](../../src/sentinel/generator.py) sends `BUSINESS_SHARE = 0.95` of normal transactions to a random
  `CURRENT` account and the rest to `SAVINGS`. Derived from those constants (estimate, not measured), a business
  account sees about 19 transactions per minute and a retail account about one every 19 minutes.
- Labelled fraud episodes are always placed on retail accounts. With the default `--fraud-rate 0.001` per tick, that
  is about 3 episodes per minute at 50 TPS (estimate).
- Benign noise that can trip rules is deliberate: 0.05% of transactions come from a non-home city, and 3% go to a
  never-seen payee.
- In [detection.sql](../../infra/flink/sql/detection.sql), the `retail` view (`account_type = 'SAVINGS'`) feeds R1-R4.

## Consequences
- **Business accounts are not monitored by any rule in this repo.** This is a deliberate, stated gap, not an
  oversight.
- The 50 TPS load exercises ingestion, the temporal join and `txns.enriched` at full rate. The rule operators see only
  the retail share, about 2.5 TPS (estimate). The latency result therefore holds at 50 TPS ingest, but it says nothing
  about rule-state size or `MATCH_RECOGNIZE` cost at 50 TPS of retail traffic.
- `fct_rule_precision` reflects this synthetic mix. It proves the pipeline end to end; it does not calibrate the rules.
- The model has only outgoing payments (the contract has no direction field). Typologies that need inflows, such as
  pass-through or mule accounts with rapid in-and-out movement, cannot be built on this data.
- The generator is deterministic for a given seed. Restarting it replays the same `txn_id`s, which the DQ gate
  correctly flags as duplicates.

## What changes at 100x scale
- Real portfolios need scenarios per segment: retail, business, NRI, high-net-worth and others. Thresholds come from
  below-the-line testing and peer-group or own-history baselines. Business scenarios, for example turnover against
  declared turnover, round amounts and rapid in-out, need credit and debit legs in the contract.
- Once every segment is monitored, the rule operators see the full volume. State size and parallelism then have to be
  planned per rule family (ADR-002).
- Load tests use heavy-tailed per-account activity, where a few accounts are very hot and most are quiet, instead of
  uniform choice within a segment. Hot keys are what break keyed state and partitions.
- Scenario coverage becomes a governed artefact: each customer segment maps to the scenarios that monitor it, and an
  unmonitored segment is a recorded, approved exception.
