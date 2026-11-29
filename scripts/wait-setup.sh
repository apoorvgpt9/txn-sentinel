#!/usr/bin/env bash
# Block until the one-shot setup containers of the active compose profiles have exited successfully.
set -euo pipefail
oneshots=$(docker compose config --services | grep -xE 'bootstrap|flink-sql' || true)
for s in $oneshots; do
  for _ in $(seq 300); do
    state=$(docker compose ps -a --format '{{.State}} {{.ExitCode}}' "$s")
    case "$state" in
      "exited 0") echo "setup job $s: ok"; continue 2 ;;
      exited*) echo "setup job $s failed ($state)"; docker compose logs --tail 80 "$s"; exit 1 ;;
    esac
    sleep 2
  done
  echo "setup job $s did not finish"; exit 1
done
