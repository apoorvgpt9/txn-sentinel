import json
import uuid

import psycopg
from confluent_kafka import Producer

from .conftest import BOOTSTRAP, PG_DSN, consume


def test_produce_consume_one_message(make_topic):
    topic = make_topic()
    marker = uuid.uuid4().hex
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    p.produce(topic, json.dumps({"marker": marker}).encode())
    assert p.flush(10) == 0
    got = consume(topic, lambda v: v.get("marker") == marker, timeout=20)
    assert got == [{"marker": marker}]


def test_postgres_is_up():
    with psycopg.connect(PG_DSN) as conn:
        assert conn.execute("select 1").fetchone() == (1,)
