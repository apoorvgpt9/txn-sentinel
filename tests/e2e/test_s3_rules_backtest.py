"""Stretch 3: rule configuration as versioned data, guarded against drift from the deployed Flink SQL, and a backtest
that replays bronze Parquet through every version and reproduces the stream's own alert ids for the active ones."""

import json
import re
from pathlib import Path

import psycopg
import pytest

from .conftest import PG_DSN
from .test_m4_batch import run_dag, sh

DETECTION_SQL = (Path(__file__).resolve().parents[2] / "infra/flink/sql/detection.sql").read_text()


def active_params():
    with psycopg.connect(PG_DSN) as conn:
        return dict(conn.execute("select rule_id, params from governance.rule_versions where status = 'active'"))


def test_rule_versions_are_immutable_and_single_active():
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute(
                "update governance.rule_versions set params = '{}' where rule_id = 'R1' and rule_version = 'v1'"
            )
        with pytest.raises(psycopg.errors.UniqueViolation):
            conn.execute(
                "update governance.rule_versions set status = 'active' where rule_id = 'R1' and rule_version = 'v2'"
            )
        assert conn.execute("select count(*) from case_mgmt.audit_log where entity like 'rule:%'").fetchone()[0] >= 8


def test_active_versions_match_the_deployed_flink_sql():
    """The registry is the source of truth; this fails if someone edits detection.sql without a new version."""
    p = active_params()
    sql = re.sub(r"\s+", " ", DETECTION_SQL)
    assert f"PATTERN (A{{{p['R1']['min_txns']}}}) WITHIN INTERVAL '{p['R1']['window_s'] // 60}' MINUTE" in sql
    assert f"BETWEEN {p['R2']['band_low']} AND {p['R2']['band_high']}" in sql
    assert f"PATTERN (S{{{p['R2']['min_txns']}}}) WITHIN INTERVAL '{p['R2']['window_s'] // 3600}' HOUR" in sql
    assert f"> {p['R3']['min_km']} );" in sql and f"WITHIN INTERVAL '{p['R3']['window_s'] // 60}' MINUTE" in sql
    assert f"> {p['R4']['multiple']} * median_30d" in sql and f"n_30d >= {p['R4']['min_prior'] + 1}" in sql
    assert f"INTERVAL '{p['R4']['lookback_s'] // 86400}' DAY PRECEDING" in sql


def test_backtest_reproduces_stream_alerts_and_compares_versions():
    run_dag()  # seal the latest landed files into bronze
    out = sh("/opt/dbt-venv/bin/python", "-m", "sentinel.backtest", "--json").stdout
    res = {(r["rule_id"], r["rule_version"]): r for r in json.loads(out)}
    assert set(res) == {(r, v) for r in ("R1", "R2", "R3", "R4") for v in ("v1", "v2")}
    for rule in ("R1", "R2", "R3", "R4"):
        active = res[(rule, "v1")]
        assert active["status"] == "active" and active["stream_alerts"] >= 1, active
        # Same semantics, same evidence => the same content-hash alert ids as the stream produced.
        assert active["stream_alerts_reproduced"] == active["stream_alerts"], active
        assert active["precision"] is not None and 0 <= active["precision"] <= 1
    # Stricter candidates can only lose alerts: R4 v2 is a pure filter of v1 (10x instead of 5x the median).
    assert res[("R4", "v2")]["alerts"] <= res[("R4", "v1")]["alerts"]
    assert res[("R1", "v2")]["alerts"] <= res[("R1", "v1")]["alerts"]
