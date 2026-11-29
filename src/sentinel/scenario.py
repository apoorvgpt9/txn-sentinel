"""Building blocks for hand-crafted scenarios, shared by `make demo` and the e2e tests.

They go through the real entry points only: core-banking inserts (-> CDC), contract-valid txns on txns.raw,
and Kafka reads. Nothing writes to downstream tables directly.
"""

import json
import time
import uuid
from collections.abc import Callable

import psycopg
from confluent_kafka import Consumer, KafkaError, Producer

from sentinel import settings
from sentinel.contract import CONTRACT_DIR, make_validator

VALIDATE = make_validator(json.loads((CONTRACT_DIR / "txns.raw.schema.json").read_text()))
CITY = {"Mumbai": (19.076, 72.8777), "Delhi": (28.6139, 77.209), "Pune": (18.5204, 73.8567)}


def consume(topic: str, predicate: Callable[[dict], bool] | None = None, *, n: int = 1, timeout: float = 30.0) -> list:
    """Read the topic from the beginning until n JSON messages match predicate (or timeout)."""
    c = Consumer(
        {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP,
            "group.id": f"scenario-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    out: list = []
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(out) < n:
            msg = c.poll(0.5)
            if msg is None or msg.value() is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())
            value = json.loads(msg.value())
            if predicate is None or predicate(value):
                out.append(value)
    finally:
        c.close()
    return out


def retail_accounts(names: list[str], kyc_tier: str = "MIN") -> tuple[str, dict[str, str]]:
    """A fresh customer with one SAVINGS account per name, created in core banking so it flows through CDC."""
    n = uuid.uuid4().int % 90_000 + 9_900_000
    accts = {k: f"ACC-{n + i:07d}" for i, k in enumerate(names)}
    cust = f"CUST-{n % 1_000_000:06d}"
    with psycopg.connect(settings.pg_dsn(), autocommit=True) as conn:
        conn.execute(
            "insert into core.customers (customer_id, full_name, phone, home_city, kyc_tier, created_at) "
            "values (%s, %s, '+91-00000-99999', 'Mumbai', %s, now())",
            (cust, f"Customer {cust[5:]}", kyc_tier),
        )
        for a in accts.values():
            conn.execute(
                "insert into core.accounts (account_id, customer_id, account_type, opened_at) "
                "values (%s, %s, 'SAVINGS', now())",
                (a, cust),
            )
    # Accounts must be in Flink's versioned CDC table before the event time of their first txn.
    got = consume(
        "cdc.accounts", lambda v: v["after"] and v["after"]["account_id"] in accts.values(), n=len(accts), timeout=60
    )
    assert len(got) == len(accts), "accounts did not arrive on cdc.accounts"
    time.sleep(1)
    return cust, accts


def txn(
    account: str, amount: float, payee: int, city: str = "Mumbai", ts: int | None = None, fraud: str | None = None
) -> dict:
    lat, lon = CITY[city]
    t = {
        "txn_id": f"TXN-{uuid.uuid4().hex[:20]}",
        "event_ts": ts or int(time.time() * 1000),
        "account_id": account,
        "channel": "UPI",
        "amount": amount,
        "currency": "INR",
        "payee_id": f"payee-{payee:06d}@fakeupi",
        "city": city,
        "lat": lat,
        "lon": lon,
        "device_id": "DEV-9999999",
        "card_masked": None,
        "is_injected_fraud": fraud is not None,
        "injected_pattern": fraud,
    }
    VALIDATE(t)
    return t


def send(txns: list[dict]) -> None:
    p = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})
    for t in txns:
        p.produce("txns.raw", key=t["account_id"], value=json.dumps(t).encode())
    assert p.flush(10) == 0
