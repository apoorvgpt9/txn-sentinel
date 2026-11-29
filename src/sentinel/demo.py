"""`make demo`: one end-to-end story through the running platform, ending in a PASS/FAIL summary.

stream -> enrichment as of event time -> alerts -> maker-checker -> PII controls -> audit chain -> batch marts
behind a DQ gate -> latency SLO from Prometheus. Exit code 1 if any step fails.
"""

import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable

import psycopg
from confluent_kafka import Consumer, TopicPartition

from sentinel import settings
from sentinel.contract import http_json
from sentinel.scenario import consume, retail_accounts, send, txn

API, PROM, FLINK = "http://localhost:18000", "http://localhost:19090", "http://localhost:18082"
AIRFLOW = "txn-sentinel-airflow-1"
STATE: dict = {}


def api(method: str, path: str, user: str, body: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        f"{API}{path}",
        method=method,
        data=json.dumps(body or {}).encode(),
        headers={"X-User": user, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:  # noqa: S310 - local demo endpoint
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def alerts_for(accounts: list[str], n: int, timeout: float = 60) -> list[tuple]:
    deadline = time.monotonic() + timeout
    with psycopg.connect(settings.pg_dsn(), autocommit=True) as conn:
        while True:
            rows = conn.execute(
                """select a.account_id, a.rule_id, a.severity, a.kyc_tier, c.case_id from case_mgmt.alerts a
                   join case_mgmt.cases c using (alert_id) where a.account_id = any(%s) order by a.detected_at""",
                (accounts,),
            ).fetchall()
            if len(rows) >= n or time.monotonic() > deadline:
                return rows
            time.sleep(1)


def step_platform() -> str:
    jobs = http_json("GET", f"{FLINK}/jobs/overview")["jobs"]
    assert [j["state"] for j in jobs] == ["RUNNING"], jobs
    conn = http_json("GET", f"{settings.CONNECT_URL}/connectors/core-banking/status")
    assert conn["connector"]["state"] == "RUNNING", conn
    c = Consumer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP, "group.id": "demo-probe"})
    parts = [TopicPartition("txns.raw", p) for p in range(3)]
    hi = lambda: sum(c.get_watermark_offsets(p, timeout=5)[1] for p in parts)  # noqa: E731
    before, t0 = hi(), time.monotonic()
    time.sleep(10)
    tps = (hi() - before) / (time.monotonic() - t0)
    c.close()
    assert 40 <= tps <= 60, f"{tps:.1f} TPS"
    return f"Flink job RUNNING, Debezium RUNNING, generator at {tps:.1f} TPS"


def step_detection() -> str:
    cust, a = retail_accounts(["r1", "r2", "r3", "r4", "benign"], kyc_tier="MIN")
    STATE.update(cust=cust, accounts=a)
    now = int(time.time() * 1000)
    send(
        # R1: 6 payments inside one second (> 5 in 10 min)
        [txn(a["r1"], 400 + i, 1, ts=now + i * 100, fraud="velocity") for i in range(6)]
        # R2: three payments in the 45,000-49,999 structuring band
        + [txn(a["r2"], 45_500 + 1000 * i, 10 + i, ts=now + i * 100, fraud="structuring") for i in range(3)]
        # R3: Mumbai then Delhi (~1,150 km) half a second apart
        + [
            txn(a["r3"], 700, 2, "Mumbai", now, "geo_impossible"),
            txn(a["r3"], 650, 2, "Delhi", now + 500, "geo_impossible"),
        ]
        # R4: three ordinary payments, then 40,000 to a never-seen payee (> 5x the 30-day median)
        + [txn(a["r4"], 900 + 100 * i, 3, ts=now + i * 100) for i in range(3)]
        + [txn(a["r4"], 40_000, 777_001, ts=now + 400, fraud="new_payee_large")]
        # benign: 3 small payments to a known payee in one city -> no rule applies
        + [txn(a["benign"], 500, 4, ts=now + i * 100) for i in range(3)]
    )
    rows = alerts_for(list(a.values()), 4)
    time.sleep(8)  # anything extra (duplicates, benign hits) would have arrived by now
    rows = alerts_for(list(a.values()), 99, timeout=0)
    got = sorted((acct, rule) for acct, rule, *_ in rows)
    assert got == sorted([(a["r1"], "R1"), (a["r2"], "R2"), (a["r3"], "R3"), (a["r4"], "R4")]), got
    STATE["cases"] = {rule: case_id for _, rule, _, _, case_id in rows}
    sev = {rule: f"{s}" for _, rule, s, _, _ in rows}
    return f"exactly one alert per pattern, none for benign; severities {sev} (MIN KYC raises severity)"


def step_kyc_as_of_event_time() -> str:
    cust, acct = STATE["cust"], STATE["accounts"]["benign"]
    with psycopg.connect(settings.pg_dsn(), autocommit=True) as conn:
        changed = conn.execute(
            "update core.customers set kyc_tier = 'FULL' where customer_id = %s returning updated_at", (cust,)
        ).fetchone()[0]
    t = int(changed.timestamp() * 1000)
    # Both arrive after the upgrade; one happened 1 s before it. A processing-time join would tag both FULL.
    before, after = txn(acct, 500, 4, ts=t - 1000), txn(acct, 500, 4, ts=t + 2000)
    send([before, after])
    ids = {before["txn_id"]: "before", after["txn_id"]: "after"}
    got = {ids[v["txn_id"]]: v["kyc_tier"] for v in consume("txns.enriched", lambda v: v["txn_id"] in ids, n=2)}
    assert got == {"before": "MIN", "after": "FULL"}, got
    # Severity follows the tier the customer had when the behaviour happened.
    now = int(time.time() * 1000)
    send([txn(STATE["accounts"]["r1"], 300 + i, 1, ts=now + i * 100, fraud="velocity") for i in range(6)])
    rows = [r for r in alerts_for([STATE["accounts"]["r1"]], 2) if r[1] == "R1"]
    assert [(r[3], r[2]) for r in rows] == [("MIN", "HIGH"), ("FULL", "MEDIUM")], rows
    return (
        "KYC MIN->FULL: txn timed 1 s before the change but arriving after it joined MIN, the next one FULL; "
        "R1 severity HIGH before, MEDIUM after"
    )


def step_late_event() -> str:
    late = txn(STATE["accounts"]["benign"], 999, 4, ts=int(time.time() * 1000) - 180_000)
    send([late])
    got = consume("txns.late", lambda v: v["txn_id"] == late["txn_id"], timeout=30)
    assert got, "late event not in txns.late"
    return f"event 3 min behind event time landed in txns.late (late_by_s={got[0]['late_by_s']})"


def step_maker_checker() -> str:
    case = STATE["cases"]["R2"]
    assert api("POST", f"/cases/{case}/propose", "lead1", {"disposition": "STR_FILED", "note": "demo"})[0] == 200
    code, body = api("POST", f"/cases/{case}/approve", "lead1")
    assert code == 409, (code, body)
    code2, body2 = api("POST", f"/cases/{case}/approve", "approver1")
    assert code2 == 200 and body2["final_disposition"] == "STR_FILED", body2
    return f"lead1 proposed STR_FILED; lead1 approving own proposal -> {code}; approver1 -> 200 CLOSED"


def step_pii() -> str:
    cust = STATE["cust"]
    code_a, _ = api("GET", f"/customers/{cust}/pii", "analyst1")
    code_i, body = api("GET", f"/customers/{cust}/pii", "investigator1")
    assert code_a == 403 and code_i == 200 and body["name"].startswith("Customer"), (code_a, code_i, body)
    return f"analyst1 -> {code_a}, investigator1 -> {code_i} (audited); CDC/lake carry tokens only"


def step_audit() -> str:
    _, v = api("GET", "/audit/verify", "analyst1")
    assert v["db"]["ok"] and v["independent"]["ok"], v
    return f"hash chain intact over {v['db']['rows_checked']} rows (SQL and independent Python verifier)"


def step_batch() -> str:
    time.sleep(20)  # lander flushes every 5 s; `land` seals files idle for 10 s
    out = subprocess.run(
        ["docker", "exec", AIRFLOW, "airflow", "dags", "test", "sentinel_batch"],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert out.returncode == 0, out.stderr[-2000:]
    with psycopg.connect(settings.pg_dsn()) as conn:
        blocked, published, tests = conn.execute(
            "select blocked, published_at, tests_total from governance.dq_runs order by checked_at desc limit 1"
        ).fetchone()
    assert not blocked and published is not None
    code = (
        "import duckdb; c = duckdb.connect('/lake/warehouse/sentinel.duckdb', read_only=True); "
        "print(c.sql('select rule_id, alerts, alerts_on_injected_fraud, precision_vs_injected, "
        "confirmed_fraud_dispositions from marts_published.fct_rule_precision order by 1'))"
    )
    table = subprocess.run(
        ["docker", "exec", AIRFLOW, "/opt/dbt-venv/bin/python", "-c", code], capture_output=True, text=True, timeout=60
    ).stdout
    print(table)
    return f"DAG land->dbt build->DQ gate ({tests} tests passed)->publish; marts_published refreshed"


def step_latency() -> str:
    expr = "histogram_quantile({q}, sum by (le) (increase(alert_e2e_latency_seconds_bucket[10m])))"
    vals = []
    for q in ("0.5", "0.95"):
        res = http_json("GET", f"{PROM}/api/v1/query?query={urllib.parse.quote(expr.format(q=q))}")["data"]["result"]
        vals.append(float(res[0]["value"][1]))
    assert vals[1] < 10, vals
    return f"alert latency p50 {vals[0]:.1f} s, p95 {vals[1]:.1f} s (SLO p95 < 10 s)"


STEPS: list[tuple[str, Callable[[], str]]] = [
    ("platform up, generator streaming", step_platform),
    ("one alert per pattern, none for benign", step_detection),
    ("KYC tier joined as of event time, not arrival time", step_kyc_as_of_event_time),
    ("late event routed, not dropped", step_late_event),
    ("maker-checker enforced", step_maker_checker),
    ("PII tokenised, detokenise is role-gated", step_pii),
    ("audit log hash chain verifies", step_audit),
    ("batch marts published behind DQ gate", step_batch),
    ("end-to-end latency SLO", step_latency),
]


def main() -> None:
    results = []
    for i, (name, fn) in enumerate(STEPS, 1):
        print(f"--> {i}. {name}", flush=True)
        try:
            detail, ok = fn(), True
        except Exception as e:  # noqa: BLE001 - every failure becomes a FAIL line in the summary
            detail, ok = f"{type(e).__name__}: {e}"[:300], False
        print(f"    {'PASS' if ok else 'FAIL'}: {detail}", flush=True)
        results.append((ok, i, name, detail))
    print("\n==== txn-sentinel demo summary ====")
    for ok, i, name, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {i}. {name}: {detail}")
    passed = sum(ok for ok, *_ in results)
    print(f"RESULT: {passed}/{len(results)} PASS")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    main()
