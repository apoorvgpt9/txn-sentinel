# Airflow standalone (single container) + an isolated venv for dbt-duckdb and the batch steps,
# so dbt's dependency pins never fight Airflow's.
FROM apache/airflow:2.10.3-python3.11
USER root
RUN install -d -o airflow -g root /opt/dbt-venv
USER airflow
# extra_ca: optional CA bundle for builds behind a TLS-inspecting corporate proxy (empty file otherwise).
RUN --mount=type=secret,id=extra_ca,target=/run/secrets/extra_ca,uid=50000 \
    cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem 2>/dev/null || true; \
    python -m venv /opt/dbt-venv && \
    PIP_CERT=/tmp/ca.pem /opt/dbt-venv/bin/pip install --no-cache-dir \
        dbt-core==1.11.17 dbt-duckdb==1.11.1 duckdb==1.5.5 "psycopg[binary]==3.3.9" \
        openlineage-dbt==1.55.0 && rm -f /tmp/ca.pem
ENV PYTHONPATH=/opt/sentinel/src DBT_PROFILES_DIR=/opt/sentinel/dbt
