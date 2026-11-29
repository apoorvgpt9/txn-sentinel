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
- Rules are SQL literals, not data. Changing a threshold means editing `detection.sql`, bumping `rule_version` by hand,
  and redeploying, and a changed plan generally cannot restore old Flink state. "Rules as data, with backtests" is a
  SPEC stretch item that is not built.
- Precision against injected labels is only as good as the generator's typologies (ADR-009). It proves the pipeline,
  not real-world efficacy.
- Recall is not measured: no mart counts injected episodes that raised no alert.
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
