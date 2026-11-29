"""M5: Prometheus has the end-to-end alert latency metric and p95 < 10 s at the default 50 TPS; every
dashboard signal is scrapable and the provisioned Grafana dashboard + Postgres datasource work."""

import time

import httpx

PROM = "http://localhost:19090"
GRAFANA = "http://localhost:13000"
P95 = "histogram_quantile(0.95, sum by (le) (increase(alert_e2e_latency_seconds_bucket[10m])))"


def q(expr):
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": expr}, timeout=10)
    r.raise_for_status()
    return r.json()["data"]["result"]


def scalar(expr):
    res = q(expr)
    return float(res[0]["value"][1]) if res else None


def test_alert_latency_p95_under_10s_at_default_tps():
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:  # enough alerts for a meaningful p95 (generator emits ~3/min)
        n = scalar("sum(increase(alert_e2e_latency_seconds_count[10m]))") or 0
        if n >= 10:
            break
        time.sleep(10)
    assert n >= 10, f"only {n} alerts observed"
    tps = scalar("sum(rate(generator_txns_total[1m]))")
    assert tps is not None and 40 <= tps <= 60, tps  # the measurement is at the default 50 TPS
    p95 = scalar(P95)
    assert p95 is not None and p95 < 10, p95
    p50 = scalar(P95.replace("0.95", "0.50"))
    print(f"alert latency over last 10 min: n={n:.0f} p50={p50:.2f}s p95={p95:.2f}s at {tps:.1f} TPS")


def test_every_dashboard_signal_is_scraped():
    up = {r["metric"]["job"]: r["value"][1] for r in q("max by (job) (up)")}
    assert up == {j: "1" for j in ("redpanda", "flink", "generator", "alert-sink", "api", "lander")}, up
    lag_groups = {
        r["metric"]["redpanda_group"]
        for r in q(
            "sum by (redpanda_group) (redpanda_kafka_max_offset - on (redpanda_topic, redpanda_partition) "
            "group_right redpanda_kafka_consumer_group_committed_offset)"
        )
    }
    assert {"flink-detection", "alert-sink", "lake-lander"} <= lag_groups
    late = scalar(
        'sum(rate(redpanda_kafka_records_produced_total{redpanda_topic="txns.late"}[5m])) / '
        'sum(rate(redpanda_kafka_records_produced_total{redpanda_topic="txns.raw"}[5m]))'
    )
    assert late is not None and 0 <= late < 0.05
    assert q("flink_jobmanager_numRunningJobs")[0]["value"][1] == "1"


def test_grafana_dashboard_and_postgres_panels():
    dash = httpx.get(f"{GRAFANA}/api/dashboards/uid/txn-sentinel", timeout=10)
    assert dash.status_code == 200
    titles = {p["title"] for p in dash.json()["dashboard"]["panels"]}
    assert {
        "Alert latency p50 / p95 (s)",
        "Consumer lag by group (records)",
        "Late-event rate",
        "DQ gate pass rate (24 h)",
        "Open cases by age",
    } <= titles
    body = {
        "queries": [
            {
                "refId": "A",
                "datasource": {"uid": "pg"},
                "rawSql": "select count(*) from case_mgmt.cases",
                "format": "table",
            }
        ],
        "from": "now-1h",
        "to": "now",
    }
    r = httpx.post(f"{GRAFANA}/api/ds/query", json=body, timeout=10)
    assert r.status_code == 200, r.text
    assert r.json()["results"]["A"]["frames"][0]["data"]["values"][0][0] > 0
