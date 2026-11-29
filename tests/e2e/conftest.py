import os
import uuid
from collections.abc import Callable, Iterator

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from sentinel.scenario import consume, retail_accounts, send, txn  # noqa: F401 - re-exported for the tests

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
