# ADR-001: Redpanda instead of Apache Kafka

## Status
Accepted

## Context
The platform needs a Kafka-protocol log and a schema registry for the `txns.raw` contract. It has to run on a 4 vCPU /
16 GB machine, with every service under a `mem_limit` and the total under 10 GB (SPEC C1), next to Flink, Kafka
Connect/Debezium, Airflow and Postgres. Every client speaks only the Kafka protocol:
- `confluent-kafka` in the [generator](../../src/sentinel/generator.py) and the
  [alert sink](../../src/sentinel/alert_sink.py);
- the Flink Kafka SQL connector;
- Debezium's Connect worker;
- Redpanda Connect.

## Options considered
- **Apache Kafka (KRaft) plus a separate Schema Registry** (Confluent SR, Karapace or Apicurio). Pros: the reference
  implementation and what most banks run; full KIP coverage by definition. Cons: two JVM services to size inside the
  budget, and Confluent SR is under the Confluent Community License. KRaft removed ZooKeeper, so the "fewer processes"
  argument is weaker than it was.
- **Redpanda.** Pros: one native binary serving the Kafka API, a Confluent-API-compatible Schema Registry and
  Prometheus metrics; memory capped explicitly with `--memory`; `rpk` for health checks. Cons: Business Source License,
  which bank procurement will review; a smaller operator community; Kafka feature parity must be checked per feature.

## Decision
Run one Redpanda node: `redpandadata/redpanda:v24.2.7` with `--smp 1 --memory 768M --mode dev-container`, a 1,024 MiB
`mem_limit`, and the Schema Registry in the same container ([docker-compose.yml](../../docker-compose.yml)).

The image comes from Docker Hub, because the build VM's proxy blocks `docker.redpanda.com` and SPEC C6 prefers Docker
Hub anyway. The tag is pinned, not the digest.

[bootstrap.py](../../src/sentinel/bootstrap.py) creates the topics explicitly at replication factor 1. `txns.raw` and
`txns.enriched` get 3 partitions, keyed by `account_id`. It registers the contract through the Confluent-compatible
REST API.

## Consequences
- One container replaces broker plus registry, which leaves budget for the Flink JVMs.
  [test_compose_budget.py](../../tests/unit/test_compose_budget.py) enforces the 10 GB cap in CI.
- Application code depends only on the Kafka protocol and the Confluent SR API, so moving to Kafka is configuration.
  Observability is the exception: [prometheus.yml](../../infra/prometheus/prometheus.yml) and the
  [dashboard](../../infra/grafana/dashboards/txn-sentinel.json) use Redpanda metric names. v24.2 has no consumer-lag
  metric, so lag is computed as max offset minus committed offset. Those queries would need rewriting.
- A single node at RF 1 in dev-container mode, whose developer defaults relax durability, means losing the broker
  loses data. That is fine for a demo and says nothing about production.
- There are no ACLs or TLS, so any client on the compose network can write to any topic.
- Debezium's Connect worker is still a JVM, so the ingest path keeps one.

## What changes at 100x scale
5,000 TPS is about 1.5 MB/s of JSON on `txns.raw`, at roughly 300 bytes per message (estimate). That is modest for any
Kafka-compatible system. The real work is durability, isolation and operations:
- A managed cluster in an India region (RBI's payment-data localisation directive): Amazon MSK or Confluent, or
  Redpanda BYOC to stay on Redpanda.
- RF 3, `min.insync.replicas=2` and `acks=all`. The generator's idempotent producer already implies `acks=all`.
  Replicas are rack-aware across three AZs, with follower fetching to cut cross-AZ reads.
- Tiered storage, so multi-year retention of raw and CDC topics does not set broker disk size.
- Partitions sized up front. Adding them later remaps `account_id` keys and breaks per-account ordering.
- Confluent Schema Registry, which is API-compatible with what `bootstrap.py` and `contract.py` call. AWS Glue Schema
  Registry has a different API.
- mTLS or SASL per service, with topic ACLs.
