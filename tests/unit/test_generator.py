import itertools
import json
import random
import statistics

import pytest

from sentinel.contract import CONTRACT_DIR, ContractViolation, make_validator
from sentinel.generator import Account, Factory, World, km, plan

CITIES = {
    "Mumbai": (19.076, 72.8777),
    "Delhi": (28.6139, 77.209),
    "Pune": (18.5204, 73.8567),
    "Kolkata": (22.5726, 88.3639),
    "Chennai": (13.0827, 80.2707),
}
WORLD = World(
    [
        Account(f"ACC-{i:07d}", "CURRENT" if i % 20 == 0 else "SAVINGS", sorted(CITIES)[i % 5], i)
        for i in range(1, 201)
    ],
    CITIES,
)
VALIDATE = make_validator(json.loads((CONTRACT_DIR / "txns.raw.schema.json").read_text()))


def take(seed, n=500, fraud_rate=0.02):
    return list(itertools.islice(plan(seed, 50, WORLD, fraud_rate, 0.01), n))


def test_plan_is_deterministic_per_seed():
    assert take(7) == take(7)
    assert [t["txn_id"] for _, t, _ in take(7)] != [t["txn_id"] for _, t, _ in take(8)]


def test_generated_txns_satisfy_contract_and_are_time_ordered():
    events = take(3, 2000)
    for _, txn, _ in events:
        VALIDATE({"event_ts": 1_800_000_000_000, **txn})
    assert [due for due, _, _ in events] == sorted(due for due, _, _ in events)
    assert any(t["is_injected_fraud"] for _, t, _ in events) and any(late for *_, late in events)


def test_contract_rejects_bad_records():
    _, txn, _ = take(1, 1)[0]
    good = {"event_ts": 1_800_000_000_000, **txn}
    for bad in (
        {**good, "amount": -5},
        {**good, "account_id": "1234"},
        {**good, "extra": 1},
        {k: v for k, v in good.items() if k != "txn_id"},
    ):
        with pytest.raises(ContractViolation):
            VALIDATE(bad)


@pytest.mark.parametrize("seed", range(20))
def test_episodes_meet_the_rule_preconditions(seed):
    f = Factory(random.Random(seed), WORLD)
    vel = f.episode("velocity")
    assert len(vel) >= 6 and vel[-1][0] - vel[0][0] < 600  # R1: > 5 txns in 10 min
    st = f.episode("structuring")
    assert len(st) == 3 and all(45_000 <= t["amount"] <= 49_999 for _, t in st)
    assert st[-1][0] - st[0][0] < 24 * 3600  # R2: >= 3 in 24 h
    (o1, a), (o2, b) = f.episode("geo_impossible")
    assert km((a["lat"], a["lon"]), (b["lat"], b["lon"])) > 500 and o2 - o1 < 3600  # R3
    *hist, (_, big) = f.episode("new_payee_large")
    assert big["amount"] > 5 * statistics.median(t["amount"] for _, t in hist)  # R4
    assert big["payee_id"] not in {t["payee_id"] for _, t in hist}
    assert not any(t["is_injected_fraud"] for _, t in hist) and big["is_injected_fraud"]
    for ep in (vel, st):
        assert len({t["account_id"] for _, t in ep}) == 1


def test_episodes_only_touch_retail_accounts():
    retail = {a.account_id for a in WORLD.accounts if a.account_type == "SAVINGS"}
    fraud = [t for _, t, _ in take(11, 3000, fraud_rate=0.05) if t["injected_pattern"]]
    assert fraud and all(t["account_id"] in retail for t in fraud)
