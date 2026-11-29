"""Batch pipeline: land -> dbt build -> DQ gate -> publish. A failed gate records dq_incidents and skips publish."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

STEP = (
    "/opt/dbt-venv/bin/python -m sentinel.batch {step} --run-id '{{{{ run_id }}}}' --target /tmp/dbt/{{{{ run_id }}}}"
)
# dbt-ol wraps dbt and emits OpenLineage events per model to Marquez (it looks `dbt` up on PATH).
DBT = "PATH=/opt/dbt-venv/bin:$PATH {exe} {cmd} --project-dir /opt/sentinel/dbt --target-path /tmp/dbt/{{{{ run_id }}}}"

with DAG(
    "sentinel_batch",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["txn-sentinel"],
) as dag:
    land = BashOperator(task_id="land", bash_command=STEP.format(step="land"))
    # dbt exits 1 when a test fails; that is the gate's decision to make, so only exit codes > 1 fail here.
    build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT.format(exe='dbt-ol', cmd='build')}; rc=$?; {DBT.format(exe='dbt', cmd='source freshness')}; "
            '[ "$rc" -le 1 ] || exit "$rc"'
        ),
    )
    gate = BashOperator(task_id="dq_gate", bash_command=STEP.format(step="gate"), skip_on_exit_code=99)
    publish = BashOperator(task_id="publish", bash_command=STEP.format(step="publish"))
    land >> build >> gate >> publish
