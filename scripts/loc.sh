#!/usr/bin/env bash
# Hand-written Python + SQL lines (non-blank; comments counted, stricter than cloc) excluding tests, generated files and dbt target/.
# SPEC C4 budget: 5000.
set -euo pipefail
cd "$(dirname "$0")/.."
files=$(git ls-files --cached --others --exclude-standard -- '*.py' '*.sql' \
  | grep -vE '^(tests/|dbt/target/|dbt/dbt_packages/|docs/agent/)' || true)
total=0
for f in $files; do
  [ -f "$f" ] || continue
  n=$(grep -cvE '^\s*$' "$f" || true)
  printf '%6d  %s\n' "$n" "$f"
  total=$((total + n))
done
echo "------"
printf '%6d  TOTAL (budget 5000)\n' "$total"
[ "$total" -le 5000 ]
