#!/usr/bin/env bash
# Runs the governance/case-management DDL with dev-only secrets taken from the environment (.env).
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d bank \
  -v app_pw="$APP_DB_PASSWORD" -v hmac_key="$PII_HMAC_KEY" \
  -f /docker-entrypoint-initdb.d/sql/governance.sql
