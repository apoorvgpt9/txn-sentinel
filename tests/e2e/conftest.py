import os
import time
import uuid
from collections.abc import Callable, Iterator

import pytest
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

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
