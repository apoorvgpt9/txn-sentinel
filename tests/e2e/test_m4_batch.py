"""M4: run the batch DAG once => marts exist and precision is computed per rule; a deliberately corrupted
landed batch is caught by the DQ gate, recorded in dq_incidents, and NOT published."""

import json
import subprocess
import time
import uuid

import httpx
import psycopg
import pytest

from .conftest import PG_DSN, retail_accounts, send, txn
from .test_m3_case_mgmt import API

AIRFLOW = "txn-sentinel-airflow-1"


def sh(*cmd, stdin=None, check=True):
    return subprocess.run(
        ["docker", "exec", "-i", AIRFLOW, *cmd], input=stdin, capture_output=True, text=True, check=check, timeout=600
    )


def duck(sql):
    """Query the warehouse read-only inside the Airflow container (DuckDB lives on the lake volume)."""
    code = (
        "import duckdb, json, sys; c = duckdb.connect('/lake/warehouse/sentinel.duckdb', read_only=True); "
        "print(json.dumps(c.execute(sys.stdin.read()).fetchall(), default=str))"
    )
    return json.loads(sh("/opt/dbt-venv/bin/python", "-c", code, stdin=sql).stdout)


def run_dag():
    out = sh("airflow", "dags", "test", "sentinel_batch", check=False)
    assert out.returncode == 0, out.stdout[-3000:] + out.stderr[-3000:]
    with psycopg.connect(PG_DSN) as conn:
        return conn.execute(
            "select run_id, blocked, published_at, tests_failed from governance.dq_runs "
            "order by checked_at desc limit 1"
        ).fetchone()


@pytest.fixture(scope="module")
def labelled_alerts():
    """One injected (labelled) instance per rule, flowing generator-contract -> Flink -> alerts -> cases."""
    a, now = retail_accounts(["r1", "r2", "r3", "r4"])[1], int(time.time() * 1000)
    send(
        [txn(a["r1"], 300 + i, 1, ts=now + i * 100, fraud="velocity") for i in range(6)]
        + [txn(a["r2"], 46_000 + i, 10 + i, ts=now + i * 100, fraud="structuring") for i in range(3)]
        + [
            txn(a["r3"], 500, 2, "Mumbai", now, "geo_impossible"),
            txn(a["r3"], 500, 2, "Delhi", now + 300, "geo_impossible"),
        ]
        + [txn(a["r4"], 1000, 3, ts=now + i * 100) for i in range(3)]
        + [txn(a["r4"], 50_000, 654_321, ts=now + 400, fraud="new_payee_large")]
    )
    deadline = time.monotonic() + 90
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        while time.monotonic() < deadline:
            cases = conn.execute(
                "select c.case_id from case_mgmt.cases c join case_mgmt.alerts al using (alert_id) "
                "where al.account_id = any(%s)",
                (list(a.values()),),
            ).fetchall()
            if len(cases) >= 4:
                break
            time.sleep(1)
    assert len(cases) >= 4
    # One disposition so precision_vs_dispositions is computed from real maker-checker output.
    cid = cases[0][0]
    hdr = {"X-User": "investigator1"}
    assert httpx.post(f"{API}/cases/{cid}/propose", headers=hdr, json={"disposition": "CONFIRMED_FRAUD"}).is_success
    assert httpx.post(f"{API}/cases/{cid}/approve", headers={"X-User": "approver1"}).is_success
    time.sleep(20)  # lander flushes every 5 s; the land step seals files untouched for 10 s
    return a


def test_dag_builds_and_publishes_marts_with_precision_per_rule(labelled_alerts):
    run_id, blocked, published_at, failed = run_dag()
    assert (blocked, failed) == (False, 0) and published_at is not None, run_id
    rows = duck(
        "select rule_id, alerts, alerts_on_injected_fraud, precision_vs_injected "
        "from marts_published.fct_rule_precision order by rule_id"
    )
    assert [r[0] for r in rows] == ["R1", "R2", "R3", "R4"]
    for rule_id, alerts, on_injected, precision in rows:
        assert alerts >= 1 and on_injected >= 1 and 0 < precision <= 1, (rule_id, alerts, on_injected, precision)
    assert duck("select count(*) from marts_published.fct_alert_sla")[0][0] > 0
    # Point-in-time dim: exactly one current row per customer.
    assert (
        duck(
            "select count(*) - count(distinct customer_id) from marts_published.dim_customer_risk_360 "
            "where valid_to is null"
        )[0][0]
        == 0
    )
    assert duck("select count(*) from marts_published.fct_alert_sla where case_status = 'CLOSED'")[0][0] >= 1


# Hand-crafted corrupted batch, landed as if the stream had delivered it. Partition 99 keeps the Kafka
# coordinates unique so redelivery-dedup does not hide anything.
DUP = f"TXN-{uuid.uuid4().hex[:20]}"
CORRUPT = [
    # 1-2: same txn_id twice with different amounts -> unique(txn_id) on stg_txns_raw fails
    {"txn_id": DUP, "event_ts": 0, "account_id": "ACC-0000001", "channel": "UPI", "amount": 10.0},
    {"txn_id": DUP, "event_ts": 0, "account_id": "ACC-0000001", "channel": "UPI", "amount": 99.0},
    # 3: missing account_id -> not_null(account_id) fails
    {"txn_id": f"TXN-{uuid.uuid4().hex[:20]}", "event_ts": 0, "account_id": None, "channel": "UPI", "amount": 5.0},
    # 4: channel outside the contract's enum -> accepted_values(channel) fails
    {
        "txn_id": f"TXN-{uuid.uuid4().hex[:20]}",
        "event_ts": 0,
        "account_id": "ACC-0000002",
        "channel": "CASH",
        "amount": 5.0,
    },
]
WRITE_FIXTURE = """
import duckdb, json, sys, os, time
rows, path = json.loads(sys.stdin.read()), sys.argv[1]
os.makedirs(os.path.dirname(path), exist_ok=True)
now = int(time.time() * 1000)
con = duckdb.connect()
con.execute('''create table t (topic varchar, partition int, "offset" bigint, kafka_key varchar,
            kafka_ts_ms bigint, value varchar)''')
for i, r in enumerate(rows):
    r["event_ts"] = now
    con.execute("insert into t values ('txns.raw', 99, ?, null, ?, ?)", [i, now, json.dumps(r)])
con.execute(f"copy t to '{path}' (format parquet)")
os.utime(path, (time.time() - 60, time.time() - 60))  # finished writing a minute ago -> sealed by `land`
"""


def test_corrupted_batch_blocks_publish(labelled_alerts):
    before = duck("select max(as_of) from marts_published.fct_alert_sla")
    day = time.strftime("%Y-%m-%d", time.gmtime())
    name = f"zz-corrupt-{uuid.uuid4().hex[:6]}.parquet"
    sh(
        "/opt/dbt-venv/bin/python",
        "-c",
        WRITE_FIXTURE,
        f"/lake/landing/txns_raw/dt={day}/{name}",
        stdin=json.dumps(CORRUPT),
    )
    try:
        run_id, blocked, published_at, failed = run_dag()
        assert blocked and published_at is None and failed >= 3, run_id
        with psycopg.connect(PG_DSN) as conn:
            nodes = {
                r[0] for r in conn.execute("select node from governance.dq_incidents where run_id = %s", (run_id,))
            }
        assert {
            "test.sentinel.unique_stg_txns_raw_txn_id.",
            "test.sentinel.not_null_stg_txns_raw_account_id.",
            "test.sentinel.accepted_values_stg_txns_raw_channel__UPI__CARD__IMPS.",
        } <= {n[: n.rfind(".") + 1] for n in nodes}
        assert duck("select max(as_of) from marts_published.fct_alert_sla") == before  # nothing published
    finally:
        sh("rm", "-f", f"/lake/raw/txns_raw/dt={day}/{name}", f"/lake/landing/txns_raw/dt={day}/{name}")
