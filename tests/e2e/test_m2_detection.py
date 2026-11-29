"""M2: one hand-crafted instance of each pattern => exactly one alert each; benign sequence => none;
a late event lands in txns.late. Needs the stream profile (Flink job + generator moving event time)."""

import hashlib
import json
import time
import uuid

import psycopg
import pytest
from confluent_kafka import Producer

from sentinel.contract import CONTRACT_DIR, make_validator

from .conftest import BOOTSTRAP, PG_DSN, consume

VALIDATE = make_validator(json.loads((CONTRACT_DIR / "txns.raw.schema.json").read_text()))
CITY = {"Mumbai": (19.076, 72.8777), "Delhi": (28.6139, 77.209), "Pune": (18.5204, 73.8567)}


@pytest.fixture(scope="module")
def accounts():
    """Fresh retail accounts for this run, created through the core-banking DB so they flow via CDC."""
    n = uuid.uuid4().int % 90_000 + 9_900_000
    names = ["r1", "r2", "r3", "r4", "benign", "late"]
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


def txn(account, amount, payee, city="Mumbai", ts=None):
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
        "is_injected_fraud": False,
        "injected_pattern": None,
    }
    VALIDATE(t)
    return t


def send(txns):
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for t in txns:
        p.produce("txns.raw", key=t["account_id"], value=json.dumps(t).encode())
    assert p.flush(10) == 0


def test_one_alert_per_pattern_and_none_for_benign(accounts):
    a, now = accounts, int(time.time() * 1000)
    seq = []
    # R1: 6 small payments within 1 second (> 5 in 10 min) -> exactly one velocity alert.
    seq += [txn(a["r1"], 500 + i, 1, ts=now + i * 100) for i in range(6)]
    # R2: 3 payments of 45k-49,999 (structuring band) -> one structuring alert. Only 3 txns, so no R1.
    seq += [txn(a["r2"], 45_500 + 1000 * i, 10 + i, ts=now + i * 100) for i in range(3)]
    # R3: Mumbai then Delhi (~1,150 km) 0.5 s apart -> one geo-impossible alert.
    seq += [txn(a["r3"], 700, 2, "Mumbai", now), txn(a["r3"], 650, 2, "Delhi", now + 500)]
    # R4: 3 ordinary payments to a known payee, then 40,000 to a brand-new payee: 40,000 > 5 x median
    # (median of {900, 1000, 1100, 40000} = 1,050) -> one new-payee-large alert. 4 txns, so no R1.
    seq += [txn(a["r4"], 900 + 100 * i, 3, ts=now + i * 100) for i in range(3)]
    seq += [txn(a["r4"], 40_000, 777_777, ts=now + 400)]
    # Benign, deliberately near every threshold, expecting zero alerts:
    #  - 5 txns in the window (R1 needs > 5); only 2 in the structuring band (R2 needs 3);
    #  - Mumbai -> Pune is ~120 km (R3 needs > 500 km);
    #  - payee 41 is new at 46,000 but there are only 2 prior txns (R4 needs >= 3);
    #  - payee 42 is new at 2,500, which is < 5 x median 2,500 (R4 needs > 5x).
    seq += [
        txn(a["benign"], 800, 4, "Mumbai", now),
        txn(a["benign"], 900, 4, "Mumbai", now + 100),
        txn(a["benign"], 46_000, 41, "Mumbai", now + 200),
        txn(a["benign"], 47_000, 41, "Mumbai", now + 300),
        txn(a["benign"], 2_500, 42, "Pune", now + 400),
    ]
    send(seq)

    ours = set(a.values())
    # Alerts arrive ~6 s after the last event; keep listening well past that to catch any duplicates.
    alerts = consume("alerts.v1", lambda v: v["account_id"] in ours, n=99, timeout=45)
    by_account = {}
    for al in alerts:
        by_account.setdefault(al["account_id"], []).append(al)
    assert {k: [x["rule_id"] for x in by_account.get(v, [])] for k, v in a.items() if k != "late"} == {
        "r1": ["R1"],
        "r2": ["R2"],
        "r3": ["R3"],
        "r4": ["R4"],
        "benign": [],
    }
    by_id = {t["txn_id"]: t for t in seq}
    for al in alerts:
        assert {"alert_id", "rule_version", "evidence_txn_ids", "detected_at"} <= al.keys()
        assert all(by_id[t]["account_id"] == al["account_id"] for t in al["evidence_txn_ids"])
        key = "|".join([al["rule_id"], al["rule_version"], ",".join(al["evidence_txn_ids"])])
        assert al["alert_id"] == hashlib.sha256(key.encode()).hexdigest()  # deterministic => replay-safe
        assert al["severity"] in {"HIGH", "CRITICAL"}  # MIN-KYC customer raises severity


def test_late_event_lands_in_txns_late(accounts):
    late = txn(accounts["late"], 1234, 5, ts=int(time.time() * 1000) - 3 * 60_000)  # 3 minutes late
    send([late])
    got = consume("txns.late", lambda v: v["txn_id"] == late["txn_id"], timeout=60)
    assert got and got[0]["late_by_s"] >= 120
    assert not consume("txns.enriched", lambda v: v["txn_id"] == late["txn_id"], timeout=5)
