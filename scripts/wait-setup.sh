#!/usr/bin/env bash
# Block until the one-shot setup containers of the active compose profiles have exited successfully.
set -euo pipefail
oneshots=$(docker compose config --services | grep -xE 'bootstrap|flink-sql' || true)
for s in $oneshots; do
  docker compose wait "$s" > /dev/null || { echo "setup job $s failed"; docker compose logs --tail 50 "$s"; exit 1; }
  echo "setup job $s: ok"
done
