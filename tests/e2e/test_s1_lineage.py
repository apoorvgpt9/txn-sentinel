"""Stretch 1: OpenLineage events from Airflow (provider) and dbt (dbt-ol) land in Marquez with dataset lineage."""

import urllib.parse

import httpx

from .test_m4_batch import run_dag

MARQUEZ = "http://localhost:15000/api/v1"
DUCK_NS = "duckdb:///lake/warehouse/sentinel.duckdb"


def test_dag_run_publishes_task_and_dataset_lineage_to_marquez():
    run_dag()
    jobs = {
        j["name"] for j in httpx.get(f"{MARQUEZ}/namespaces/txn-sentinel/jobs", params={"limit": 200}).json()["jobs"]
    }
    # Airflow tasks (job-level) and every dbt model run (dataset-level) are recorded.
    assert {"sentinel_batch.land", "sentinel_batch.dbt_build", "sentinel_batch.dq_gate"} <= jobs
    assert "dbt-run-sentinel.sentinel.marts.sentinel.fct_rule_precision.build.run" in jobs
    node = f"dataset:{DUCK_NS}:sentinel.marts.fct_rule_precision"
    graph = httpx.get(f"{MARQUEZ}/lineage", params={"nodeId": node, "depth": 6}).json()["graph"]
    datasets = {n["id"].removeprefix(f"dataset:{DUCK_NS}:") for n in graph if n["type"] == "DATASET"}
    # The mart traces back through staging to the bronze sources it was built from.
    assert {
        "sentinel.staging.stg_alerts",
        "sentinel.staging.stg_txns_raw",
        "sentinel.raw.txns_raw",
        "sentinel.raw.alerts_v1",
    } <= datasets
    ns = urllib.parse.quote(DUCK_NS, safe="")
    fields = httpx.get(f"{MARQUEZ}/namespaces/{ns}/datasets/sentinel.marts.fct_rule_precision").json()["fields"]
    assert "precision_vs_injected" in {f["name"] for f in fields}  # schema facet from the dbt contract
