"""Stretch 2: a backward-compatible v2 of the txns.raw contract is accepted and flows through unchanged consumers;
an incompatible change is refused by the Schema Registry."""

import time
import uuid

from sentinel import settings
from sentinel.contract import ContractViolation, evolution_demo, fetch_registered_schema, make_validator

from .conftest import consume, send, txn


def test_compatible_v2_accepted_breaking_change_rejected_and_consumers_unaffected():
    results = {name: (ok, outcome) for name, ok, outcome in evolution_demo(settings.SCHEMA_REGISTRY_URL)}
    ok, outcome = results["breaking-amount-as-string.schema.json"]
    assert not ok and "HTTP 409" in outcome  # amount: number -> string breaks every existing reader
    ok, outcome = results["v2-add-merchant-category.schema.json"]
    assert ok and outcome.startswith("registered")  # optional field: old events stay valid under v2

    latest = fetch_registered_schema(settings.SCHEMA_REGISTRY_URL, "txns.raw-value")
    assert "merchant_category" in latest["properties"]
    validate = make_validator(latest)
    v1_event = txn("ACC-0000001", 250.0, 1)
    validate(v1_event)  # producers still on v1 keep passing the (now v2) contract
    v2_event = {**txn("ACC-0000001", 260.0, 1), "merchant_category": "5411"}
    validate(v2_event)
    bad = {**v2_event, "txn_id": f"TXN-{uuid.uuid4().hex[:20]}", "amount": "26000"}
    try:
        validate(bad)
        raise AssertionError("string amount must violate the contract")
    except ContractViolation:
        pass

    # Flink declares only the columns it uses, so the new field passes through without a redeploy.
    v2_event["event_ts"] = int(time.time() * 1000)
    send([v2_event])
    assert consume("txns.enriched", lambda v: v["txn_id"] == v2_event["txn_id"], timeout=60)
