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
