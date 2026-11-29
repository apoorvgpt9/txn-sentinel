# ADR-012: Rules before machine learning

## Status
Accepted

## Context
The SPEC makes "no ML model" a non-goal. This ADR explains why that is the right order for AML, not just a scope cut.

A reporting entity files suspicious transaction reports (STRs) with FIU-IND under PMLA. Investigators, internal audit
and the regulator all need to know *why* an alert fired and what was done about it. A model would also need labels,
meaning confirmed fraud or a filed STR. Those are rare, arrive weeks after the transaction (when the case closes), and
do not exist on day one.

## Options considered
- **Supervised transaction scoring.** Pros: learns patterns nobody wrote down. Cons: no labels at the start, and the
  labels that do arrive are imbalanced and delayed. Every alert still needs a defensible explanation, and the model
  needs model-risk validation and drift monitoring.
- **Unsupervised anomaly detection.** Pros: needs no labels. Cons: "unusual" is not a typology. False positives are
  high and hard to explain, and there is no ground truth to tune against.
- **Deterministic, versioned rules mapped to known typologies.** Pros: each alert carries its own explanation; compliance
  can review the thresholds; it works on day one; and it generates the labels a model will need. Cons: rigid, gameable
  once thresholds leak, prone to false positives, manually tuned, and blind to novel patterns.

## Decision
Rules R1-R4 only, in [detection.sql](../../infra/flink/sql/detection.sql): velocity, structuring, geo-impossible, and
large first payment to a new payee.
- **Every alert carries:**
  - `rule_id` and a `rule_version` literal (`v1`);
  - the evidence `txn_id`s;
  - a `details` string with the numbers that tripped the rule (structuring total, city pair, amount vs 30-day median);
  - a severity derived from the rule and the KYC tier as of event time (ADR-003).
- **No label leakage.** The evaluation labels (`is_injected_fraud`, `injected_pattern`) are not declared in Flink's
  source table, so no rule can read them.
- **Feedback loop.** [fct_rule_precision](../../dbt/models/marts/fct_rule_precision.sql) computes precision per rule
  version two ways: against the injected labels, and against maker-checker dispositions (`CONFIRMED_FRAUD` or
  `STR_FILED` among closed cases, workflow in [governance.sql](../../infra/postgres/init/sql/governance.sql)). Those
  closed-case dispositions are the labels a later model would train on.

## Consequences
- Each alert explains itself. Each disposition is proposed by one person, approved by another, and recorded in the
  hash-chained audit log (ADR-007).
- Rule parameters are versioned data in `governance.rule_versions` (immutable params, one active version per rule,
  every change audited), and [backtest.py](../../src/sentinel/backtest.py) replays a day of bronze Parquet through
  every version, reporting alerts, precision and recall per version and reproducing the stream's alert ids for the
  active ones. The streaming SQL is still hand-written: promoting a version means editing `detection.sql` and
  redeploying (a changed plan generally cannot restore old Flink state), and an e2e test fails if the deployed SQL
  drifts from the active versions ([test_s3_rules_backtest.py](../../tests/e2e/test_s3_rules_backtest.py)).
- Precision against injected labels is only as good as the generator's typologies (ADR-009). It proves the pipeline,
  not real-world efficacy.
- Recall is measured only by the backtest (episodes reconstructed from labels); the precision mart has no recall.
- Novel typologies are missed by construction.

## What changes at 100x scale
- A real scenario library runs to dozens of rules across segments. That needs:
  - rules stored as versioned data;
  - backtests over the lake before promotion;
  - below-the-line testing to set thresholds;
  - alert-volume budgets agreed with operations.
- ML enters as a **second stage**, not a replacement: an alert-prioritisation model trained on closed-case dispositions
  and STR outcomes. It has reason codes, independent validation, champion/challenger rollout and drift monitoring.
  Rules remain the explainable floor that regulators expect.
- Features come from the lake and stay point-in-time correct (the `dim_customer_risk_360` pattern), so training never
  sees the future.
- Network analytics over payees and devices (mule rings, fan-in/fan-out) is a separate class of detection, beyond both
  rules and transaction-level models.
