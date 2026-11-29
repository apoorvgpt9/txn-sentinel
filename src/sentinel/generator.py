"""Synthetic payment switch: produces txns.raw at a target TPS with labelled fraud episodes.

The *sequence* of transactions is fully deterministic for a given (--seed, --tps, seeded core-banking data);
only event_ts comes from the wall clock. Labels (is_injected_fraud, injected_pattern) are for evaluation only.
"""

import argparse
import asyncio
import heapq
import itertools
import json
import logging
import math
import os
import random
import time
from collections.abc import Iterator
from dataclasses import dataclass

import psycopg
from confluent_kafka import Producer
from prometheus_client import Counter, start_http_server

from sentinel import ids, settings
from sentinel.contract import fetch_registered_schema, make_validator

log = logging.getLogger("generator")
PATTERNS = ("velocity", "structuring", "geo_impossible", "new_payee_large")
BUSINESS_SHARE = 0.95  # business CURRENT accounts carry most volume; retail rules see ~1 txn/20 min/account
TRAVEL_RATE = 0.0005  # benign txn from a non-home city
NEW_PAYEE_RATE = 0.03  # benign payment to a never-seen payee

TXNS = Counter("generator_txns_total", "Transactions produced", ["pattern"])
LATE = Counter("generator_late_txns_total", "Transactions produced with event time > 2 min in the past")


@dataclass(frozen=True)
class Account:
    account_id: str
    account_type: str
    home_city: str
    index: int


@dataclass(frozen=True)
class World:
    accounts: list[Account]
    cities: dict[str, tuple[float, float]]


def load_world(dsn: str) -> World:
    with psycopg.connect(dsn) as conn:
        cities = {c: (float(la), float(lo)) for c, la, lo in conn.execute("select city, lat, lon from core.ref_cities")}
        rows = conn.execute(
            """select a.account_id, a.account_type, c.home_city from core.accounts a
               join core.customers c using (customer_id) where a.status = 'ACTIVE' order by a.account_id"""
        ).fetchall()
    return World([Account(a, t, h, int(a[4:])) for a, t, h in rows], cities)


def km(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Haversine distance; the Flink R3 rule uses the same formula."""
    (la1, lo1), (la2, lo2) = (map(math.radians, a), map(math.radians, b))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(h))


class Factory:
    def __init__(self, rng: random.Random, world: World) -> None:
        self.rng, self.world = rng, world
        self.retail = [a for a in world.accounts if a.account_type == "SAVINGS"]
        self.business = [a for a in world.accounts if a.account_type == "CURRENT"]

    def regular_payee(self, acct: Account) -> str:
        return ids.payee_vpa((acct.index * 31 + self.rng.randrange(8)) % 100_000)

    def new_payee(self) -> str:
        return ids.payee_vpa(self.rng.randrange(100_000, 1_000_000))

    def small_amount(self, acct: Account) -> float:
        median, sigma = (2500, 1.0) if acct.account_type == "CURRENT" else (800, 0.8)
        return max(1.0, round(self.rng.lognormvariate(math.log(median), sigma), 2))

    def txn(self, acct: Account, amount: float, payee: str, city: str, pattern: str | None = None) -> dict:
        lat, lon = self.world.cities[city]
        channel = self.rng.choices(("UPI", "CARD", "IMPS"), (70, 20, 10))[0]
        return {
            "txn_id": f"TXN-{self.rng.getrandbits(80):020x}",
            "account_id": acct.account_id,
            "channel": channel,
            "amount": round(amount, 2),
            "currency": "INR",
            "payee_id": payee,
            "city": city,
            "lat": lat,
            "lon": lon,
            "device_id": f"DEV-{acct.index:07d}",
            "card_masked": ids.masked_card(acct.index) if channel == "CARD" else None,
            "is_injected_fraud": pattern is not None,
            "injected_pattern": pattern,
        }

    def normal(self) -> dict:
        r = self.rng
        acct = r.choice(self.business) if r.random() < BUSINESS_SHARE else r.choice(self.retail)
        city = r.choice(sorted(self.world.cities)) if r.random() < TRAVEL_RATE else acct.home_city
        payee = self.new_payee() if r.random() < NEW_PAYEE_RATE else self.regular_payee(acct)
        return self.txn(acct, self.small_amount(acct), payee, city)

    def episode(self, pattern: str) -> list[tuple[float, dict]]:
        """A labelled fraud instance as (offset_seconds, txn) pairs on one retail account."""
        r, acct = self.rng, self.rng.choice(self.retail)
        home = acct.home_city
        if pattern == "velocity":  # 6-8 payments inside 4 minutes (R1 threshold: > 5 in 10 min)
            offs = sorted(r.uniform(0, 240) for _ in range(r.randint(6, 8)))
            return [(o, self.txn(acct, self.small_amount(acct), self.regular_payee(acct), home, pattern)) for o in offs]
        if pattern == "structuring":  # 3 payments just under the 50k reporting line within 5 minutes
            offs = sorted(r.uniform(0, 300) for _ in range(3))
            return [(o, self.txn(acct, r.uniform(45_000, 49_999), self.new_payee(), home, pattern)) for o in offs]
        if pattern == "geo_impossible":  # home city, then a city > 800 km away 1-10 minutes later
            here = self.world.cities[home]
            far = r.choice(sorted(c for c, p in self.world.cities.items() if km(here, p) > 800))
            return [
                (0.0, self.txn(acct, self.small_amount(acct), self.regular_payee(acct), home, pattern)),
                (
                    r.uniform(60, 600),
                    self.txn(acct, self.small_amount(acct), self.regular_payee(acct), far, pattern),
                ),
            ]
        # new_payee_large: 3 ordinary payments (unlabelled history), then a first payment to a new payee
        # at 8-20x the account's typical amount. Spread over 15 minutes so it never looks like velocity.
        hist = [(300.0 * k, self.txn(acct, self.small_amount(acct), self.regular_payee(acct), home)) for k in range(3)]
        amounts = sorted(t["amount"] for _, t in hist)
        big = self.txn(acct, amounts[1] * r.uniform(8, 20), self.new_payee(), home, "new_payee_large")
        return [*hist, (900.0, big)]


def plan(seed: int, tps: float, world: World, fraud_rate: float, late_rate: float) -> Iterator[tuple[int, dict, int]]:
    """Deterministic schedule of (due_tick, txn, late_by_ms). One tick = 1/tps seconds."""
    rng = random.Random(seed)
    factory = Factory(rng, world)
    heap: list[tuple[int, int, dict, int]] = []
    seq = itertools.count()
    for tick in itertools.count():
        late_ms = rng.randint(150_000, 600_000) if rng.random() < late_rate else 0
        heapq.heappush(heap, (tick, next(seq), factory.normal(), late_ms))
        if rng.random() < fraud_rate:
            for offset_s, txn in factory.episode(rng.choice(PATTERNS)):
                heapq.heappush(heap, (tick + max(1, round(offset_s * tps)), next(seq), txn, 0))
        while heap and heap[0][0] <= tick:
            due, _, txn, late = heapq.heappop(heap)
            yield due, txn, late


async def run(args: argparse.Namespace) -> int:
    validate = make_validator(fetch_registered_schema(args.registry, "txns.raw-value"))
    world = load_world(args.pg_dsn)
    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "enable.idempotence": True,
            "linger.ms": 10,
            "compression.type": "lz4",
        }
    )
    failures: list[str] = []

    def on_delivery(err: object, _msg: object) -> None:
        if err is not None:
            failures.append(str(err))

    start, sent = time.monotonic(), 0
    events = plan(args.seed, args.tps, world, args.fraud_rate, args.late_rate)
    for due, txn, late_ms in itertools.islice(events, args.count or None):
        delay = start + due / args.tps - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        txn = {"event_ts": int(time.time() * 1000) - late_ms, **txn}
        validate(txn)  # raises ContractViolation -> process exits non-zero (fail fast)
        producer.produce("txns.raw", key=txn["account_id"], value=_dumps(txn), on_delivery=on_delivery)
        producer.poll(0)
        TXNS.labels(txn["injected_pattern"] or "none").inc()
        if late_ms:
            LATE.inc()
        sent += 1
        if failures:
            raise RuntimeError(f"delivery failed: {failures[0]}")
    if producer.flush(30) or failures:
        raise RuntimeError(f"delivery failed or timed out: {failures[:1]}")
    log.info("produced %d txns (seed %d)", sent, args.seed)
    return sent


def _dumps(obj: dict) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tps", type=float, default=float(os.environ.get("GEN_TPS", 50)))
    # No seed => a fresh one per start, so a restarted generator never replays txn ids that are already in the lake
    # (the DQ gate would rightly block on duplicate business keys). Pass --seed / GEN_SEED for a reproducible run.
    p.add_argument(
        "--seed", type=int, default=int(os.environ.get("GEN_SEED") or random.SystemRandom().randrange(2**31))
    )
    p.add_argument("--count", type=int, default=0, help="stop after N txns (0 = run forever)")
    p.add_argument(
        "--fraud-rate",
        type=float,
        default=float(os.environ.get("GEN_FRAUD_RATE", 0.001)),
        help="probability per tick of starting a labelled fraud episode",
    )
    p.add_argument(
        "--late-rate",
        type=float,
        default=float(os.environ.get("GEN_LATE_RATE", 0.001)),
        help="share of txns emitted 2.5-10 minutes after their event time",
    )
    p.add_argument("--metrics-port", type=int, default=int(os.environ.get("GEN_METRICS_PORT", 0)))
    p.add_argument("--bootstrap", default=settings.KAFKA_BOOTSTRAP)
    p.add_argument("--registry", default=settings.SCHEMA_REGISTRY_URL)
    args = p.parse_args(argv)
    args.pg_dsn = settings.pg_dsn()
    return args


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    args = parse_args()
    if args.metrics_port:
        start_http_server(args.metrics_port)
    log.info("starting at %.0f TPS with seed %d", args.tps, args.seed)
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
