import asyncio
import itertools
import json
import uuid

import psycopg

from sentinel import generator, settings
from sentinel.contract import CONTRACT_DIR, http_json

from .conftest import PG_DSN, consume


def test_contract_is_registered_with_backward_compatibility():
    reg = settings.SCHEMA_REGISTRY_URL
    latest = http_json("GET", f"{reg}/subjects/txns.raw-value/versions/latest")
    assert latest["schemaType"] == "JSON"
    assert json.loads(latest["schema"]) == json.loads((CONTRACT_DIR / "txns.raw.schema.json").read_text())
    assert http_json("GET", f"{reg}/config/txns.raw-value")["compatibilityLevel"] == "BACKWARD"


def test_n_generated_txns_arrive_on_txns_raw():
    n, seed = 300, 900_000 + uuid.uuid4().int % 1000  # fresh seed => txn ids not seen before
    args = generator.parse_args(
        ["--count", str(n), "--tps", "500", "--seed", str(seed), "--fraud-rate", "0.05"]
    )
    assert asyncio.run(generator.run(args)) == n
    world = generator.load_world(args.pg_dsn)
    expected = {t["txn_id"] for _, t, _ in itertools.islice(generator.plan(seed, 500, world, 0.05, 0.001), n)}
    got = consume("txns.raw", lambda v: v["txn_id"] in expected, n=n, timeout=60)
    assert {v["txn_id"] for v in got} == expected
    assert any(v["is_injected_fraud"] for v in got)


def test_kyc_tier_update_appears_on_cdc_topics():
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        cust, tier = conn.execute(
            "select customer_id, kyc_tier from core.customers order by customer_id offset 17 limit 1"
        ).fetchone()
        new_tier = "ENHANCED" if tier != "ENHANCED" else "FULL"
        conn.execute("update core.customers set kyc_tier = %s where customer_id = %s", (new_tier, cust))

    def is_update(v):
        return v["op"] == "u" and v["after"]["customer_id"] == cust and v["after"]["kyc_tier"] == new_tier

    got = consume("cdc.customers", is_update, timeout=60)
    assert got and got[0]["before"]["kyc_tier"] == tier  # REPLICA IDENTITY FULL gives the before-image
    hist = consume(
        "cdc.kyc_history",
        lambda v: v["op"] == "c" and v["after"]["customer_id"] == cust and v["after"]["kyc_tier"] == new_tier,
        timeout=60,
    )
    assert hist, "trigger-maintained kyc_history row should be captured too"
