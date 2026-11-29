"""One-shot platform bootstrap: topics, data contracts in Schema Registry, Debezium connector. Idempotent."""

import json
import logging
import time
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

from sentinel import settings
from sentinel.contract import CONTRACT_DIR, http_json

log = logging.getLogger("bootstrap")
INFRA = Path(__file__).resolve().parents[2] / "infra"
# Keyed by account_id, so 3 partitions keep per-account order while allowing parallel consumers.
TOPICS = {"txns.raw": 3, "txns.enriched": 3, "txns.late": 1, "alerts.v1": 1}
SR_CT = "application/vnd.schemaregistry.v1+json"


def create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})
    existing = admin.list_topics(timeout=15).topics
    new = [NewTopic(t, p, 1) for t, p in TOPICS.items() if t not in existing]
    for topic, fut in admin.create_topics(new).items() if new else []:
        fut.result(timeout=15)
        log.info("created topic %s", topic)


def register_contract(subject: str, path: Path) -> int:
    reg = settings.SCHEMA_REGISTRY_URL
    http_json("PUT", f"{reg}/config/{subject}", {"compatibility": "BACKWARD"}, SR_CT)
    out = http_json(
        "POST",
        f"{reg}/subjects/{subject}/versions",
        {"schemaType": "JSON", "schema": path.read_text()},
        SR_CT,
    )
    log.info("contract %s registered with id %s", subject, out["id"])
    return out["id"]


def register_connector(name: str, path: Path, timeout_s: float = 120) -> None:
    url = settings.CONNECT_URL
    http_json("PUT", f"{url}/connectors/{name}/config", json.loads(path.read_text()))
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            st = http_json("GET", f"{url}/connectors/{name}/status")
            states = [st["connector"]["state"]] + [t["state"] for t in st["tasks"]]
            if st["tasks"] and all(s == "RUNNING" for s in states):
                log.info("connector %s running", name)
                return
            if "FAILED" in states:
                raise RuntimeError(f"connector {name} failed: {st}")
        except OSError:
            pass
        time.sleep(2)
    raise TimeoutError(f"connector {name} not RUNNING after {timeout_s}s")


def prepare_lake(root: Path = Path("/lake")) -> None:
    """Directories on the shared lake volume (lander and Airflow both run as uid 50000)."""
    if root.is_dir():
        for d in (root, root / "landing", root / "raw", root / "warehouse", root / "published"):
            d.mkdir(exist_ok=True)
            d.chmod(0o777)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    prepare_lake()
    create_topics()
    register_contract("txns.raw-value", CONTRACT_DIR / "txns.raw.schema.json")
    register_connector("core-banking", INFRA / "debezium" / "core-banking.json")


if __name__ == "__main__":
    main()
