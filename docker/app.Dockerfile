# One image for every Python service (generator, bootstrap, API/alert sink).
FROM python:3.11.10-slim-bookworm
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never PATH=/app/.venv/bin:$PATH
COPY pyproject.toml uv.lock .python-version ./
# extra_ca: optional CA bundle for builds behind a TLS-inspecting corporate proxy (empty file otherwise).
RUN --mount=type=secret,id=extra_ca,target=/run/secrets/extra_ca \
    cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem 2>/dev/null || true; \
    PIP_CERT=/tmp/ca.pem pip install --no-cache-dir uv==0.11.32 && \
    SSL_CERT_FILE=/tmp/ca.pem uv sync --frozen --no-dev --no-install-project && rm -f /tmp/ca.pem
COPY contracts ./contracts
COPY infra/debezium ./infra/debezium
COPY src ./src
ENV PYTHONPATH=/app/src
