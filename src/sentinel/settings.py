"""Connection settings from the environment. Defaults target the host-side ports of the compose stack."""

import os


def pg_dsn(user_var: str = "POSTGRES_USER", password_var: str = "POSTGRES_PASSWORD") -> str:
    if os.environ.get("PG_DSN") and user_var == "POSTGRES_USER":
        return os.environ["PG_DSN"]
    host = os.environ.get("PG_HOST", "localhost:15432")
    return f"postgresql://{os.environ[user_var]}:{os.environ[password_var]}@{host}/bank"


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081")
CONNECT_URL = os.environ.get("CONNECT_URL", "http://localhost:18083")
