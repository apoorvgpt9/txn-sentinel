# ADR-010: Data contract as JSON Schema with plain JSON on the wire

## Status
Accepted

## Context
SPEC M1 asks for a data contract on `txns.raw`, registered in Schema Registry, with the generator failing fast on a
violation; the SPEC diagram allows "Avro/JSON-Schema". There are three consumers:
- Flink, which should read the topic with built-in formats;
- the lake lander, which stores values verbatim;
- dbt, which parses at read time.

## Options considered
- **Avro in the Confluent wire format** (magic byte plus schema id). Pros: compact; every message names its schema
  version; real decimal types for money; Flink's `avro-confluent` format resolves schemas from the registry. Cons: an
  extra format jar in Flink and serializer plumbing in every producer. Payloads are also unreadable in `rpk` and
  bronze until decoded.
- **Protobuf, same wire format.** Similar trade-offs, and better for polyglot services.
- **JSON Schema in the registry, plain JSON on the wire, validated by the producer.** Pros: Flink's built-in `json`
  format reads it; bronze stays human-readable; the contract is a reviewable file. Cons: no schema id on the wire,
  enforcement only where producers validate, and money as a JSON number.

## Decision
JSON Schema:
- **The contract.** [txns.raw.schema.json](../../contracts/txns.raw.schema.json) is draft-07 with
  `additionalProperties: false`. It defines patterns for the synthetic ids, a `channel` enum, `INR` as the only
  currency, and evaluation-only labels.
- **Registration.** [bootstrap.py](../../src/sentinel/bootstrap.py) registers it as `txns.raw-value` with
  `schemaType: JSON`, and sets the subject's compatibility to `BACKWARD`.
- **Producer enforcement.** The [generator](../../src/sentinel/generator.py) fetches the latest registered version at
  start-up ([contract.py](../../src/sentinel/contract.py)) and validates every record before producing. A violation
  raises `ContractViolation` and the process exits non-zero.
- **Flink.** [detection.sql](../../infra/flink/sql/detection.sql) reads the topic with `format = 'json'` and
  `json.ignore-parse-errors = 'true'`. It does not declare the label fields, so rules cannot read them.

## Consequences
- Consumers cannot tell which schema version produced a message. A producer started before a schema change keeps
  validating against the version it fetched.
- Nothing on the broker enforces the contract, so a rogue producer can write anything to `txns.raw`.
- **Poison messages have no DLQ.** Flink skips unparseable rows and nulls fields that fail conversion. A record without
  `event_ts` maps to epoch 0 and lands in `txns.late`. Unparseable messages leave the detection path without any
  signal; they remain in `txns.raw` and bronze, where dbt tests catch structural damage. PROGRESS.md lists this as a
  known issue.
- Money is a JSON number: a float in the generator, `DECIMAL(12,2)` in Flink. That is tolerable for synthetic data,
  but not for a real payments contract.
- `BACKWARD` is enforced by the registry, not just configured: `make schema-demo`
  ([contract.py](../../src/sentinel/contract.py), candidates in [contracts/evolution](../../contracts/evolution)) registers
  a v2 that adds an optional `merchant_category` and has a change of `amount` to a string refused with HTTP 409; the
  [stretch e2e test](../../tests/e2e/test_s2_schema_evolution.py) also shows a v2 event flowing through Flink unchanged.
- Only `txns.raw` has a registered contract. `alerts.v1` is constrained where it lands (Postgres `NOT NULL` / `CHECK`)
  and the marts by enforced dbt contracts. The CDC topics and `txns.enriched` have none.

## What changes at 100x scale
- Avro or Protobuf with schema ids on the wire, and registered contracts for every topic. Money moves to integer paise
  or a decimal logical type.
- Compatibility checks against the registry run in CI on every schema change, so an incompatible change fails the
  build, not production. Broker-side schema-id validation, where offered, rejects producers that skip the serializer.
- A real DLQ: read `txns.raw` as bytes, parse in SQL or a UDF, route failures with an error reason to `txns.dlq`, and
  alert on the DLQ rate.
- Contracts get owners and SLAs. The schema already names `payments-ingest` as owner; at scale that becomes a team with
  an on-call rotation.
