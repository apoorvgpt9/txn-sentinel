"""M3: maker = checker is rejected, analysts cannot detokenise, tampering an audit row fails verification,
replayed alerts do not duplicate, raw PII never reaches the CDC topics."""

import json
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from confluent_kafka import Producer

from sentinel.governance import tokenise

from .conftest import BOOTSTRAP, PG_DSN, consume

API = os.environ.get("API_URL", "http://localhost:18000")
APP_PW = os.environ.get("APP_DB_PASSWORD", "app_dev_only")


def dsn(login):
    return f"postgresql://{login}:{APP_PW}@localhost:15432/bank"


def make_alert(customer_id="CUST-000001"):
    """A well-formed alert as the stream job would emit it (fresh timestamps keep latency metrics honest)."""
    txn = f"TXN-{uuid.uuid4().hex[:20]}"
    now = datetime.now(UTC)
    return {
        "alert_id": uuid.uuid4().hex,
        "rule_id": "R1",
        "rule_version": "v1",
        "severity": "HIGH",
        "account_id": "ACC-0000001",
        "customer_id": customer_id,
        "kyc_tier": "FULL",
        "evidence_txn_ids": [txn],
        "first_event_time": (now - timedelta(seconds=6)).isoformat(),
        "last_event_time": (now - timedelta(seconds=5)).isoformat(),
        "detected_at": now.isoformat(),
        "details": "e2e",
    }


def publish(*alerts):
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for a in alerts:
        p.produce("alerts.v1", key=a["alert_id"], value=json.dumps(a).encode())
    assert p.flush(10) == 0


def wait_case(alert_id, timeout=30):
    deadline = time.monotonic() + timeout
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        while time.monotonic() < deadline:
            row = conn.execute("select case_id from case_mgmt.cases where alert_id = %s", (alert_id,)).fetchone()
            if row:
                return row[0]
            time.sleep(0.5)
    raise AssertionError(f"no case for alert {alert_id}")


@pytest.fixture
def case_id():
    a = make_alert()
    publish(a)
    return wait_case(a["alert_id"])


def post(path, user, body=None):
    return httpx.post(f"{API}{path}", headers={"X-User": user}, json=body or {}, timeout=10)


def test_replayed_alert_creates_one_alert_and_one_case():
    a = make_alert()
    publish(a, a, a)  # e.g. Flink restart re-emitting, or an at-least-once redelivery
    wait_case(a["alert_id"])
    time.sleep(2)
    with psycopg.connect(PG_DSN) as conn:
        n_alerts = conn.execute("select count(*) from case_mgmt.alerts where alert_id = %s", (a["alert_id"],))
        n_cases = conn.execute("select count(*) from case_mgmt.cases where alert_id = %s", (a["alert_id"],))
        assert (n_alerts.fetchone()[0], n_cases.fetchone()[0]) == (1, 1)


def test_maker_cannot_be_checker(case_id):
    r = post(f"/cases/{case_id}/propose", "lead1", {"disposition": "CONFIRMED_FRAUD", "note": "e2e"})
    assert r.status_code == 200, r.text
    r = post(f"/cases/{case_id}/approve", "lead1")  # lead1 has the approver role, but proposed this case
    assert r.status_code == 409 and "maker-checker" in r.json()["detail"]
    # Even with direct DB access (bypassing the API), the trigger + CHECK constraint refuse it.
    with psycopg.connect(PG_DSN, autocommit=True) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("update case_mgmt.cases set status='CLOSED', approved_by='lead1' where case_id=%s", (case_id,))
    r = post(f"/cases/{case_id}/approve", "approver1")
    assert r.status_code == 200 and r.json()["final_disposition"] == "CONFIRMED_FRAUD"


def test_roles_gate_each_workflow_step(case_id):
    assert post(f"/cases/{case_id}/propose", "analyst1", {"disposition": "FALSE_POSITIVE"}).status_code == 403
    assert post(f"/cases/{case_id}/propose", "investigator1", {"disposition": "FALSE_POSITIVE"}).status_code == 200
    assert post(f"/cases/{case_id}/approve", "investigator2").status_code == 403  # not an approver
    assert post(f"/cases/{case_id}/approve", "approver1").status_code == 200


def test_analyst_cannot_detokenise_investigator_can(case_id):
    token = tokenise("name", "Customer 000001", os.environ.get("PII_HMAC_KEY", "").encode())
    with psycopg.connect(dsn("analyst_login")) as conn:
        assert conn.execute("select name_token from case_mgmt.v_cases where case_id=%s", (case_id,)).fetchone() == (
            token,
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("select governance.detokenise(%s)", (token,))
    with psycopg.connect(dsn("analyst_login")) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute("select full_name from core.customers limit 1")  # no path to raw PII either
    with psycopg.connect(dsn("investigator_login")) as conn:
        assert conn.execute("select governance.detokenise(%s)", (token,)).fetchone() == ("Customer 000001",)
    # Same through the API, and every detokenisation is audited.
    hdr = {"X-User": "analyst1"}
    assert httpx.get(f"{API}/customers/CUST-000001/pii", headers=hdr, timeout=10).status_code == 403
    r = httpx.get(f"{API}/customers/CUST-000001/pii", headers={"X-User": "investigator1"}, timeout=10)
    assert r.status_code == 200 and r.json()["name"] == "Customer 000001"
    with psycopg.connect(PG_DSN) as conn:
        actor = conn.execute(
            "select actor from case_mgmt.audit_log where action='detokenise' and entity=%s order by seq desc limit 1",
            (f"token:{token}",),
        ).fetchone()
    assert actor == ("investigator1",)


def test_tampering_one_audit_row_fails_verification(case_id):
    def verify():
        return httpx.get(f"{API}/audit/verify", headers={"X-User": "analyst1"}, timeout=30).json()

    assert verify()["db"]["ok"] and verify()["independent"]["ok"]
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):  # append-only even for the owner
            conn.execute("update case_mgmt.audit_log set actor = 'x' where entity = %s", (f"case:{case_id}",))
        seq, payload = conn.execute(
            "select seq, payload from case_mgmt.audit_log where entity = %s", (f"case:{case_id}",)
        ).fetchone()
        # A superuser who disables the guard trigger can change a row, but not without breaking the chain.
        conn.execute("alter table case_mgmt.audit_log disable trigger audit_immutable")
        try:
            conn.execute(
                'update case_mgmt.audit_log set payload = payload || \'{"note": "edited"}\' where seq=%s', (seq,)
            )
            v = verify()
            assert v["db"] == {"ok": False, "rows_checked": v["db"]["rows_checked"], "first_bad_seq": seq}
            assert v["independent"]["ok"] is False and v["independent"]["first_bad_seq"] == seq
        finally:
            conn.execute(
                "update case_mgmt.audit_log set payload = %s::jsonb where seq = %s", (json.dumps(payload), seq)
            )
            conn.execute("alter table case_mgmt.audit_log enable trigger audit_immutable")
    assert verify()["db"]["ok"]


def test_raw_pii_never_reaches_cdc():
    msgs = consume("cdc.customers", lambda v: v["after"] is not None, n=50, timeout=30)
    assert msgs and all("full_name" not in m["after"] and "phone" not in m["after"] for m in msgs)
    assert all(m["after"]["name_token"].startswith("tok_") for m in msgs)
