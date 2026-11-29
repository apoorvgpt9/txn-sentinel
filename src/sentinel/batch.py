"""Batch steps run by the Airflow DAG inside the dbt venv: land check -> (dbt build) -> DQ gate -> publish.

Exit code 99 from `gate` means "blocked": Airflow marks the gate skipped, so publish never runs.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import duckdb
import psycopg

from sentinel import settings

LAKE = Path("/lake")
WAREHOUSE = LAKE / "warehouse" / "sentinel.duckdb"
TOPICS = ["txns.raw", "txns.enriched", "alerts.v1", "cdc.customers", "cdc.accounts", "cdc.kyc_history", "cdc.cases"]
MARTS = ["fct_alert_sla", "fct_rule_precision", "dim_customer_risk_360"]
BLOCKED = 99


def land(run_id: str, settle_s: float = 10) -> int:
    """Seal landed files into bronze. The lander writes continuously into /lake/landing; files untouched for
    settle_s seconds are complete and are moved (atomic rename) to /lake/raw, the only place dbt reads.
    A topic that has produced nothing yet gets an empty, correctly-typed file so dbt sees zero rows, not an error."""
    con, cutoff = duckdb.connect(), time.time() - settle_s
    for topic in TOPICS:
        name = topic.replace(".", "_")
        sealed = 0
        for f in (LAKE / "landing" / name).glob("*/*.parquet"):
            if f.stat().st_mtime < cutoff:
                (LAKE / "raw" / name / f.parent.name).mkdir(parents=True, exist_ok=True)
                f.rename(LAKE / "raw" / name / f.parent.name / f.name)
                sealed += 1
        d = LAKE / "raw" / name
        files = sorted(d.glob("*/*.parquet"))
        if not files:
            (d / "dt=1970-01-01").mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""copy (select ''::varchar as topic, 0::int as partition, 0::bigint as "offset",
                    null::varchar as kafka_key, 0::bigint as kafka_ts_ms, ''::varchar as value where false)
                    to '{d}/dt=1970-01-01/empty.parquet' (format parquet)"""
            )
        rows = con.execute(f"select count(*) from read_parquet('{d}/*/*.parquet')").fetchone()[0]
        print(f"[{run_id}] {topic}: sealed {sealed} new files; bronze has {len(files)} files, {rows} rows")
    return 0


def gate(run_id: str, target: Path) -> int:
    """Turns dbt's run artifacts into a pass/block decision, recorded in governance.dq_runs/dq_incidents."""
    results = json.loads((target / "run_results.json").read_text())["results"]
    sources = target / "sources.json"
    if sources.exists():
        results += [r for r in json.loads(sources.read_text())["results"] if r["status"] == "error"]
    bad = [r for r in results if r["status"] in ("fail", "error", "runtime error")]
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    with psycopg.connect(settings.pg_dsn("batch_writer")) as conn:
        conn.execute(
            """insert into governance.dq_runs (run_id, tests_total, tests_failed, models_failed, blocked)
               values (%s, %s, %s, %s, %s) on conflict (run_id) do update set
               tests_total = excluded.tests_total, tests_failed = excluded.tests_failed,
               models_failed = excluded.models_failed, blocked = excluded.blocked""",
            (run_id, len(tests), sum(r in bad for r in tests), sum(r not in tests for r in bad), bool(bad)),
        )
        for r in bad:
            conn.execute(
                "insert into governance.dq_incidents (run_id, node, status, failures, message) values (%s,%s,%s,%s,%s)",
                (run_id, r["unique_id"], r["status"], r.get("failures"), (r.get("message") or "")[:1000]),
            )
    for r in bad:
        print(f"[{run_id}] DQ FAIL {r['unique_id']}: {r['status']} {r.get('message')}")
    print(f"[{run_id}] gate: {len(tests)} tests, {len(bad)} failures -> {'BLOCKED' if bad else 'PASS'}")
    return BLOCKED if bad else 0


def publish(run_id: str) -> int:
    """Atomically swap the validated marts into marts_published and export them as Parquet."""
    (LAKE / "published").mkdir(exist_ok=True)
    with duckdb.connect(str(WAREHOUSE)) as con:
        con.execute("begin")
        con.execute("create schema if not exists marts_published")
        for m in MARTS:
            con.execute(f"create or replace table marts_published.{m} as select * from marts.{m}")
        con.execute("commit")
        for m in MARTS:
            con.execute(f"copy marts_published.{m} to '{LAKE}/published/{m}.parquet' (format parquet)")
    with psycopg.connect(settings.pg_dsn("batch_writer")) as conn:
        conn.execute("update governance.dq_runs set published_at = now() where run_id = %s", (run_id,))
    print(f"[{run_id}] published {', '.join(MARTS)}")
    return 0


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("step", choices=["land", "gate", "publish"])
    p.add_argument("--run-id", required=True)
    p.add_argument("--target", type=Path, default=Path("/tmp/dbt-target"))
    a = p.parse_args()
    sys.exit(
        {
            "land": lambda: land(a.run_id),
            "gate": lambda: gate(a.run_id, a.target),
            "publish": lambda: publish(a.run_id),
        }[a.step]()
    )


if __name__ == "__main__":
    main()
