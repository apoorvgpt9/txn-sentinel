"""Data contracts: JSON Schemas registered in Redpanda Schema Registry; producers validate every record."""

import json
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from jsonschema import Draft7Validator

CONTRACT_DIR = Path(__file__).resolve().parents[2] / "contracts"


class ContractViolation(ValueError):
    pass


def http_json(method: str, url: str, body: Any = None, content_type: str = "application/json") -> Any:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": content_type})
    with urllib.request.urlopen(req, timeout=15) as resp:  # noqa: S310 - internal service URLs only
        raw = resp.read()
    return json.loads(raw) if raw else None


def fetch_registered_schema(registry_url: str, subject: str) -> dict:
    latest = http_json("GET", f"{registry_url}/subjects/{subject}/versions/latest")
    return json.loads(latest["schema"])


def make_validator(schema: dict) -> Callable[[dict], None]:
    v = Draft7Validator(schema)

    def validate(record: dict) -> None:
        errors = sorted(v.iter_errors(record), key=lambda e: list(e.path))
        if errors:
            e = errors[0]
            raise ContractViolation(f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}")

    return validate


SR_CT = "application/vnd.schemaregistry.v1+json"


def check_compatible(registry_url: str, subject: str, schema_text: str) -> bool:
    """Ask the registry whether a candidate schema is compatible with the subject's latest version."""
    body = {"schemaType": "JSON", "schema": schema_text}
    out = http_json("POST", f"{registry_url}/compatibility/subjects/{subject}/versions/latest", body, SR_CT)
    return bool(out["is_compatible"])


def register(registry_url: str, subject: str, schema_text: str) -> int:
    """Register a schema version; the registry rejects (HTTP 409) anything incompatible."""
    body = {"schemaType": "JSON", "schema": schema_text}
    return http_json("POST", f"{registry_url}/subjects/{subject}/versions", body, SR_CT)["id"]


def evolution_demo(registry_url: str, subject: str = "txns.raw-value") -> list[tuple[str, bool, str]]:
    """Schema-evolution walk-through: a backward-compatible v2 is accepted, a breaking change is refused."""
    import urllib.error

    results = []
    for path in sorted((CONTRACT_DIR / "evolution").glob("*.schema.json")):
        text = path.read_text()
        ok = check_compatible(registry_url, subject, text)
        try:
            outcome = f"registered as schema id {register(registry_url, subject, text)}"
        except urllib.error.HTTPError as e:
            outcome = f"rejected by registry: HTTP {e.code}"
        results.append((path.name, ok, outcome))
    return results


if __name__ == "__main__":
    from sentinel import settings

    for name, ok, outcome in evolution_demo(settings.SCHEMA_REGISTRY_URL):
        print(f"{name:45s} backward-compatible={ok!s:5s} -> {outcome}")
