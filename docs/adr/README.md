# Architecture Decision Records

Each ADR has these sections: Status, Context, Options considered, Decision, Consequences, and What changes at 100x
scale.

- [ADR-001](ADR-001-redpanda-over-kafka.md) - Redpanda instead of Apache Kafka for the log and Schema Registry.
- [ADR-002](ADR-002-flink-sql-stream-processing.md) - Flink SQL over Spark Structured Streaming and Quix Streams, with a Java MEDIAN UDAF for R4.
- [ADR-003](ADR-003-event-time-temporal-join.md) - Event-time temporal join of transactions to account and KYC tier from Debezium CDC.
- [ADR-004](ADR-004-duckdb-dbt-batch-layer.md) - DuckDB + dbt over Parquet bronze, instead of Iceberg or Snowflake; two kinds of SCD2 history.
- [ADR-005](ADR-005-airflow-orchestration.md) - Airflow standalone over Dagster; a DQ gate that skips publish via exit code 99.
- [ADR-006](ADR-006-pii-tokenisation-at-cdc.md) - Deterministic HMAC tokenisation at the CDC boundary, with audited, investigator-only detokenisation.
- [ADR-007](ADR-007-hash-chained-audit-log.md) - Hash-chained, append-only audit log with SQL and Python verifiers, and its truncation limit.
- [ADR-008](ADR-008-idempotent-sinks-over-exactly-once.md) - At-least-once delivery with content-hash alert ids and idempotent sinks, instead of exactly-once.
- [ADR-009](ADR-009-synthetic-volume-model.md) - Business accounts carry 95% of the 50 TPS; R1-R4 are retail scenarios.
- [ADR-010](ADR-010-json-schema-data-contract.md) - JSON Schema contract in the Schema Registry, enforced by the producer, plain JSON on the wire.
- [ADR-011](ADR-011-watermark-bound.md) - 5 s watermark bound instead of 2 min; everything behind the watermark goes to `txns.late`.
- [ADR-012](ADR-012-rules-before-ml.md) - Rules before ML: explainable, versioned alerts and a precision mart as the feedback loop.
