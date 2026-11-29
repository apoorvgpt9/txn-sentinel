"""Connection settings from the environment. Defaults target the host-side ports of the compose stack."""

import os


def pg_dsn(user: str | None = None) -> str:
    """Admin DSN by default (bootstrap, generator, tests); platform services pass their own least-privilege login."""
    host = os.environ.get("PG_HOST", "localhost:15432")
    if user is None:
        return f"postgresql://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}@{host}/bank"
    return f"postgresql://{user}:{os.environ['APP_DB_PASSWORD']}@{host}/bank"


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081")
CONNECT_URL = os.environ.get("CONNECT_URL", "http://localhost:18083")
