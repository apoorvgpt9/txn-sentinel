#!/usr/bin/env bash
# Separate database for Marquez (lineage metadata); dev-only password from .env.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d bank -v pw="$APP_DB_PASSWORD" <<'SQL'
CREATE ROLE marquez LOGIN PASSWORD :'pw';
CREATE DATABASE marquez OWNER marquez;
SQL
