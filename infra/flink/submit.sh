#!/usr/bin/env bash
# Submit the detection job once. Idempotent: does nothing if a job is already RUNNING (the session cluster runs
# only this job). Fails loudly if the job is not RUNNING afterwards (sql-client exits 0 even on SQL errors).
set -euo pipefail
JM=http://jobmanager:8081
running() { curl -fs "$JM/jobs/overview" | grep -q '"state":"RUNNING"'; }

if running; then echo "detection job already running"; exit 0; fi
/opt/flink/bin/sql-client.sh -f /opt/sentinel/sql/detection.sql | tee /tmp/submit.log
for _ in $(seq 60); do running && { echo "detection job RUNNING"; exit 0; }; sleep 2; done
echo "detection job did not reach RUNNING"; grep -A3 ERROR /tmp/submit.log || true; exit 1
