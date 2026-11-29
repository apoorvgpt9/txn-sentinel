import json
import os
import time
import uuid
from collections.abc import Callable, Iterator

import psycopg
import pytest
from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from sentinel.contract import CONTRACT_DIR, make_validator

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
PG_DSN = os.environ.get(
    "PG_DSN",
    f"postgresql://{os.environ.get('POSTGRES_USER', 'sentinel')}:"
    f"{os.environ.get('POSTGRES_PASSWORD', 'sentinel_dev_only')}@localhost:15432/bank",
)


@pytest.fixture
def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


@pytest.fixture
def make_topic(admin: AdminClient) -> Iterator[Callable[[], str]]:
    created: list[str] = []

    def _make(partitions: int = 1) -> str:
        name = f"test.{uuid.uuid4().hex[:8]}"
        admin.create_topics([NewTopic(name, partitions, 1)])[name].result(timeout=10)
        created.append(name)
        return name

    yield _make
    if created:
        for f in admin.delete_topics(created).values():
            f.result(timeout=10)


def consume(
    topic: str,
    predicate: Callable[[dict], bool] | None = None,
    *,
    n: int = 1,
    timeout: float = 30.0,
    from_beginning: bool = True,
    decode: Callable = None,
) -> list:
    """Consume until n messages matching predicate arrive (or timeout). Returns decoded values."""
    import json

    decode = decode or (lambda b: json.loads(b))
    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"e2e-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest" if from_beginning else "latest",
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
            value = decode(msg.value())
            if predicate is None or predicate(value):
                out.append(value)
    finally:
        c.close()
    return out


VALIDATE = make_validator(json.loads((CONTRACT_DIR / "txns.raw.schema.json").read_text()))
CITY = {"Mumbai": (19.076, 72.8777), "Delhi": (28.6139, 77.209), "Pune": (18.5204, 73.8567)}


def retail_accounts(names: list[str]) -> dict[str, str]:
    """Fresh retail accounts (one MIN-KYC customer) created in core banking so they flow through CDC."""
    n = uuid.uuid4().int % 90_000 + 9_900_000
    accts = {k: f"ACC-{n + i:07d}" for i, k in enumerate(names)}
    cust = f"CUST-{n % 1_000_000:06d}"
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute(
            "insert into core.customers (customer_id, full_name, phone, home_city, kyc_tier, created_at) "
            "values (%s, 'Test Customer', '+91-00000-99999', 'Mumbai', 'MIN', now()) on conflict do nothing",
            (cust,),
        )
        for a in accts.values():
            conn.execute(
                "insert into core.accounts (account_id, customer_id, account_type, opened_at) "
                "values (%s, %s, 'SAVINGS', now())",
                (a, cust),
            )
    # Accounts must be in the versioned CDC table before their first txn's event time.
    got = consume(
        "cdc.accounts",
        lambda v: v["after"] and v["after"]["account_id"] in accts.values(),
        n=len(accts),
        timeout=60,
    )
    assert len(got) == len(accts)
    time.sleep(1)
    return accts


def txn(account, amount, payee, city="Mumbai", ts=None, fraud=None):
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


def send(txns):
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for t in txns:
        p.produce("txns.raw", key=t["account_id"], value=json.dumps(t).encode())
    assert p.flush(10) == 0
