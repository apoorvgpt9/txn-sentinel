"""Backtest rule versions on bronze Parquet: replay the last N hours of on-time retail txns through every version in
governance.rule_versions and compare alerts, precision and recall against the generator's injected-fraud labels.

The rule semantics mirror detection.sql (MATCH_RECOGNIZE with AFTER MATCH SKIP PAST LAST ROW, WITHIN as a strict
bound, the R4 OVER windows), so for the active versions the backtest reproduces the stream's alert ids - which is
also the check that the batch re-implementation has not drifted from the deployed SQL.
Run inside the Airflow container: `make backtest`.
"""

import argparse
import hashlib
import json
import math
import statistics
import time
from collections import defaultdict, deque
from typing import NamedTuple

import duckdb
import psycopg

from sentinel import settings

LAKE = "/lake/raw"
PATTERN = {"R1": "velocity", "R2": "structuring", "R3": "geo_impossible", "R4": "new_payee_large"}
# Longest span of a generator episode per pattern (see generator.Factory.episode); only R4's last txn is labelled.
EPISODE_SPAN_MS = {"velocity": 240_000, "structuring": 300_000, "geo_impossible": 600_000, "new_payee_large": 0}
EPISODE_GAP_MS = 30 * 60_000


class Txn(NamedTuple):
    txn_id: str
    ts: int
    account_id: str
    amount: float
    payee_id: str
    lat: float
    lon: float
    fraud: bool
    pattern: str | None


def load(since_ms: int, lookback_ms: int) -> dict[str, list[Txn]]:
    """On-time retail txns (those Flink enriched as SAVINGS) with labels from txns.raw, grouped per account."""
    rows = (
        duckdb.connect()
        .execute(
            f"""
        with raw as (
            select value::json as j from read_parquet('{LAKE}/txns_raw/*/*.parquet')
            qualify row_number() over (partition by "partition", "offset") = 1
        ), parsed as (
            select j ->> 'txn_id' as txn_id, (j ->> 'event_ts')::bigint as ts, j ->> 'account_id' as account_id,
                   (j ->> 'amount')::double as amount, j ->> 'payee_id' as payee_id, (j ->> 'lat')::double as lat,
                   (j ->> 'lon')::double as lon, coalesce((j ->> 'is_injected_fraud')::boolean, false) as fraud,
                   j ->> 'injected_pattern' as pattern
            from raw
        ), enriched as (
            select distinct value::json ->> 'txn_id' as txn_id
            from read_parquet('{LAKE}/txns_enriched/*/*.parquet')
            where (value::json ->> 'account_type') = 'SAVINGS'
        )
        select p.* from parsed p join enriched e using (txn_id)
        where p.ts >= ?
        qualify row_number() over (partition by p.txn_id) = 1
        order by p.account_id, p.ts
        """,
            [since_ms - lookback_ms],
        )
        .fetchall()
    )
    by_account: dict[str, list[Txn]] = defaultdict(list)
    for r in rows:
        by_account[r[2]].append(Txn(*r))
    return by_account


def km(a: Txn, b: Txn) -> float:
    la1, lo1, la2, lo2 = map(math.radians, (a.lat, a.lon, b.lat, b.lon))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(h))


def runs(rows: list[Txn], n: int, window_ms: int) -> list[list[Txn]]:
    """PATTERN (A{n}) WITHIN window, AFTER MATCH SKIP PAST LAST ROW."""
    out, next_start = [], 0
    for end in range(n - 1, len(rows)):
        start = end - n + 1
        if start >= next_start and rows[end].ts - rows[start].ts < window_ms:
            out.append(rows[start : end + 1])
            next_start = end + 1
    return out


def evaluate(rule: str, p: dict, rows: list[Txn]) -> list[list[Txn]]:
    if rule == "R1":
        return runs(rows, p["min_txns"], p["window_s"] * 1000)
    if rule == "R2":
        band = [t for t in rows if p["band_low"] <= t.amount <= p["band_high"]]
        return runs(band, p["min_txns"], p["window_s"] * 1000)
    if rule == "R3":
        out, next_start = [], 0
        for i in range(1, len(rows)):
            a, b = rows[i - 1], rows[i]
            if i - 1 >= next_start and b.ts - a.ts < p["window_s"] * 1000 and km(a, b) > p["min_km"]:
                out.append([a, b])
                next_start = i + 1
        return out
    out, seen, window = [], set(), deque()  # R4
    for t in rows:
        window.append(t)
        while window[0].ts < t.ts - p["lookback_s"] * 1000:
            window.popleft()
        first = t.payee_id not in seen
        seen.add(t.payee_id)
        if (
            first
            and len(window) > p["min_prior"]
            and t.amount > p["multiple"] * statistics.median(w.amount for w in window)
        ):
            out.append([t])
    return out


def episodes(by_account: dict[str, list[Txn]], pattern: str, since_ms: int, until_ms: int) -> list[set[str]]:
    """Injected instances of a pattern: labelled txns per account, split where the gap exceeds 30 minutes. Episodes
    starting after until_ms may still be unfolding in the source, so they are skipped."""
    out: list[set[str]] = []
    for rows in by_account.values():
        last, keep = None, False
        for t in rows:
            if t.pattern == pattern and t.fraud and t.ts >= since_ms:
                if last is None or t.ts - last > EPISODE_GAP_MS:
                    keep = t.ts <= until_ms
                    if keep:
                        out.append(set())
                if keep:
                    out[-1].add(t.txn_id)
                last = t.ts
    return out


def stream_alert_ids(since_ms: int, known_txns: set[str]) -> dict[str, set[str]]:
    """Alert ids the stream produced in the window, limited to alerts whose evidence is all in the replayed data
    (alerts that tests publish straight to alerts.v1 have evidence the stream never saw)."""
    sql = f"""select distinct rule_id, alert_id, evidence from (
                select value::json ->> 'rule_id' as rule_id, value::json ->> 'alert_id' as alert_id,
                       from_json(value::json -> 'evidence_txn_ids', '["VARCHAR"]') as evidence,
                       epoch_ms((value::json ->> 'last_event_time')::timestamptz) as last_ms
                from read_parquet('{LAKE}/alerts_v1/*/*.parquet')
            ) where last_ms >= ?"""
    out: dict[str, set[str]] = defaultdict(set)
    for rule, alert_id, evidence in duckdb.connect().execute(sql, [since_ms]).fetchall():
        if set(evidence) <= known_txns:
            out[rule].add(alert_id)
    return out


def backtest(hours: float) -> list[dict]:
    with psycopg.connect(settings.pg_dsn("batch_writer")) as conn:
        versions = conn.execute(
            "select rule_id, rule_version, status, params from governance.rule_versions order by 1, 2"
        ).fetchall()
    now = int(time.time() * 1000)
    since = now - int(hours * 3_600_000)
    lookback = max(v[3].get("lookback_s", 0) for v in versions) * 1000
    by_account = load(since, lookback)
    last_ts = max((rows[-1].ts for rows in by_account.values()), default=now)
    streamed = stream_alert_ids(since, {t.txn_id for rows in by_account.values() for t in rows})
    results = []
    for rule, version, status, params in versions:
        alerts = [m for rows in by_account.values() for m in evaluate(rule, params, rows) if m[-1].ts >= since]
        ids = {hashlib.sha256(f"{rule}|{version}|{','.join(t.txn_id for t in m)}".encode()).hexdigest() for m in alerts}
        evidence = {t.txn_id for m in alerts for t in m}
        eps = episodes(by_account, PATTERN[rule], since, last_ts - EPISODE_SPAN_MS[PATTERN[rule]])
        hits = sum(any(t.fraud for t in m) for m in alerts)
        results.append(
            {
                "rule_id": rule,
                "rule_version": version,
                "status": status,
                "alerts": len(alerts),
                "alerts_on_injected": hits,
                "precision": round(hits / len(alerts), 3) if alerts else None,
                "episodes": len(eps),
                "recall": round(sum(bool(e & evidence) for e in eps) / len(eps), 3) if eps else None,
                "stream_alerts": len(streamed[rule]) if status == "active" else None,
                "stream_alerts_reproduced": len(ids & streamed[rule]) if status == "active" else None,
            }
        )
    return results


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__)
    a.add_argument("--hours", type=float, default=24, help="replay window ending now (default: one day)")
    a.add_argument("--json", action="store_true")
    results = backtest(a.parse_args().hours)
    if a.parse_args().json:
        print(json.dumps(results))
        return
    cols = list(results[0])
    print(" | ".join(cols))
    for r in results:
        print(" | ".join("-" if r[c] is None else str(r[c]) for c in cols))


if __name__ == "__main__":
    main()
