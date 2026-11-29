"""alerts.v1 -> case_mgmt.alerts. At-least-once consumption + content-hash primary key = no duplicate cases.

Offsets are committed only after the DB transaction commits, so a crash replays a batch and
ON CONFLICT DO NOTHING absorbs it (ADR-008). Exposes the end-to-end alert latency metric.
"""

import json
import logging
import os
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer
from prometheus_client import Counter, Histogram, start_http_server

from sentinel import settings

log = logging.getLogger("alert_sink")
INGESTED = Counter("alerts_ingested_total", "New alerts written to case management", ["rule_id"])
DUPLICATES = Counter("alerts_duplicate_total", "Alerts already present (replays / redelivery)")
LATENCY = Histogram(
    "alert_e2e_latency_seconds",
    "Event time of the last evidence txn -> alert committed in case management",
    ["rule_id"],
    buckets=(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15, 20, 30, 60, 120, 300),
)

INSERT = """
insert into case_mgmt.alerts (alert_id, rule_id, rule_version, severity, account_id, customer_id, kyc_tier,
    evidence_txn_ids, first_event_time, last_event_time, detected_at, details)
values (%(alert_id)s, %(rule_id)s, %(rule_version)s, %(severity)s, %(account_id)s, %(customer_id)s,
    %(kyc_tier)s, %(evidence_txn_ids)s, %(first_event_time)s, %(last_event_time)s, %(detected_at)s, %(details)s)
on conflict (alert_id) do nothing
"""


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def write_batch(conn: psycopg.Connection, alerts: list[dict]) -> int:
    new = 0
    with conn.transaction():
        for a in alerts:
            row = {**a, **{k: ts(a[k]) for k in ("first_event_time", "last_event_time", "detected_at")}}
            if conn.execute(INSERT, row).rowcount:
                new += 1
                INGESTED.labels(a["rule_id"]).inc()
                LATENCY.labels(a["rule_id"]).observe(time.time() - row["last_event_time"].timestamp())
            else:
                DUPLICATES.inc()
    return new


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    start_http_server(int(os.environ.get("METRICS_PORT", 8001)))
    consumer = Consumer(
        {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP,
            "group.id": "alert-sink",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(["alerts.v1"])
    with psycopg.connect(settings.pg_dsn("alert_sink")) as conn:
        while True:
            msgs = [m for m in consumer.consume(200, timeout=0.5) if m.error() is None and m.value()]
            if not msgs:
                continue
            new = write_batch(conn, [json.loads(m.value()) for m in msgs])
            consumer.commit(asynchronous=False)
            log.info("batch of %d alerts, %d new", len(msgs), new)


if __name__ == "__main__":
    main()
