import re
from pathlib import Path

COMPOSE = Path(__file__).resolve().parents[2] / "docker-compose.yml"


def services_and_limits():
    """Tiny parser for our compose file: top-level services and their mem_limit (MiB)."""
    out, current, in_services = {}, None, False
    for line in COMPOSE.read_text().splitlines():
        if re.match(r"^\S", line):
            in_services = line.startswith("services:")
            continue
        if in_services and (m := re.match(r"^  ([a-z][\w-]*):", line)):
            current = m.group(1)
            out[current] = None
        elif in_services and current and (m := re.match(r"^    mem_limit: (\d+)([mg])$", line)):
            out[current] = int(m.group(1)) * (1024 if m.group(2) == "g" else 1)
    return out


def test_every_service_has_a_mem_limit_and_total_fits_10gb():
    limits = services_and_limits()
    assert len(limits) >= 10
    assert [s for s, v in limits.items() if v is None] == []
    assert sum(limits.values()) <= 10 * 1024, limits  # SPEC C1


def test_images_are_pinned():
    images = re.findall(r"image: (\S+)", COMPOSE.read_text())
    assert images and all(":" in i and not i.endswith(":latest") for i in images)
