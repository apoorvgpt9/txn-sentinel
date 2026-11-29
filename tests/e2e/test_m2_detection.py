"""M2: one hand-crafted instance of each pattern => exactly one alert each; benign sequence => none;
a late event lands in txns.late. Needs the stream profile (Flink job + generator moving event time)."""

import hashlib
import time

import psycopg
import pytest

from .conftest import PG_DSN, consume, retail_accounts, send, txn


@pytest.fixture(scope="module")
def accounts():
    return retail_accounts(["r1", "r2", "r3", "r4", "benign", "late"])[1]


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


def test_kyc_tier_is_joined_as_of_event_time_not_arrival_time():
    """Upgrade a customer's KYC tier, then send two txns AFTER the change: one whose event time is before the change
    and one after. An event-time temporal join tags them MIN and FULL; a processing-time join would tag both FULL."""
    cust, accts = retail_accounts(["kyc"], kyc_tier="MIN")
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        changed = conn.execute(
            "update core.customers set kyc_tier = 'FULL' where customer_id = %s returning updated_at", (cust,)
        ).fetchone()[0]
    t_change = int(changed.timestamp() * 1000)
    before = txn(accts["kyc"], 500, 1, ts=t_change - 1000)  # happened before the upgrade, arrives after it
    after = txn(accts["kyc"], 500, 1, ts=t_change + 2000)
    send([before, after])
    ids = {before["txn_id"], after["txn_id"]}
    got = {v["txn_id"]: v["kyc_tier"] for v in consume("txns.enriched", lambda v: v["txn_id"] in ids, n=2, timeout=60)}
    assert got == {before["txn_id"]: "MIN", after["txn_id"]: "FULL"}
