# ADR-005: Airflow (standalone) for batch orchestration

## Status
Accepted

## Context
The batch layer is a four-step pipeline: land, then dbt build, then the DQ gate, then publish. A failed gate must
write `dq_incidents` and must not publish. The SPEC names Airflow standalone in a single container. This ADR records
why we kept it rather than switching, because "why not Dagster" is a standard interview question.

## Options considered
- **Airflow.** Pros:
  - The orchestrator BFSI data teams are most likely to already run.
  - Managed paths on every major cloud: MWAA, Cloud Composer, Astronomer.
  - Retries, run history and a UI for operators.

  Cons:
  - Task-centric, not asset-centric. dbt's model graph is invisible to it unless you add something like Cosmos.
  - The standalone mode is dev-only.
- **Dagster.** Pros: software-defined assets map one-to-one to dbt models, asset checks are a native DQ gate, and local
  testing is better. Cons: less common in regulated bank estates, with fewer hyperscaler-managed options. Interviewers
  would spend time on the tool instead of the design.
- **cron + Makefile.** Pros: zero footprint. Cons: no retries, history, or operator UI, and we would have to invent the
  "blocked" state ourselves.

## Decision
Run Airflow 2.10.3 with `airflow standalone` in one container ([docker-compose.yml](../../docker-compose.yml),
2,048 MiB `mem_limit`): scheduler and webserver, a SQLite metadata DB and the SequentialExecutor.

The DAG is [sentinel_batch.py](../../airflow/dags/sentinel_batch.py): hourly, `catchup=False`,
`max_active_runs=1`, paused at creation. It has four `BashOperator`s:
- `land`, `dq_gate` and `publish` run [batch.py](../../src/sentinel/batch.py).
- `dbt_build` runs `dbt build`, then `dbt source freshness`. It fails only on exit codes above 1. dbt exits 1 when a
  test fails, and that is the gate's call to make.
- `dq_gate` turns `run_results.json` and `sources.json` into `governance.dq_runs` / `dq_incidents` rows in Postgres.
  It exits 99 when blocked, and `skip_on_exit_code=99` marks the task skipped. `publish` keeps the default
  `all_success` trigger rule, so it is skipped too.

dbt-core, dbt-duckdb, DuckDB and psycopg are installed in an isolated venv (`/opt/dbt-venv`) inside the Airflow image
([airflow.Dockerfile](../../docker/airflow.Dockerfile)). dbt's version pins therefore never fight Airflow's
constraints. The batch steps run with that venv's interpreter.

## Consequences
- A blocked run ends with the gate and publish **skipped**, and Airflow reports the DAG run as successful. That is
  deliberate: a failed quality gate is a data decision, not an infrastructure failure, and retrying it would not help.
  It does mean alerting must watch `governance.dq_runs.blocked`, which the Grafana "DQ gate pass rate" panel reads,
  not Airflow task failures.
- SequentialExecutor runs one task at a time against SQLite. That suits four sequential tasks in development and
  nothing else.
- The hourly schedule does nothing until someone unpauses the DAG. The e2e tests trigger runs with
  `airflow dags test`.
- Airflow sees four tasks, not dbt's model graph. Per-model lineage comes from OpenLineage instead: the dbt task runs
  `dbt-ol`, which emits one event per model with input and output datasets, and the Airflow OpenLineage provider emits
  task events; both land in Marquez ([test_s1_lineage.py](../../tests/e2e/test_s1_lineage.py)).
- The gate is a few dozen lines of our own code rather than a framework feature, plus a second dependency set to
  maintain in the image.

## What changes at 100x scale
- MWAA or Astronomer, with a Postgres metadata DB and the Celery or Kubernetes executor.
- dbt runs either through Cosmos (one Airflow task per model, so retries and lineage are per model) or as a container
  task (ECS or `KubernetesPodOperator`) from a versioned dbt image, replacing the in-image venv.
- Data-aware scheduling (Airflow Datasets) on newly landed partitions instead of `@hourly`.
- Tests run incrementally on new partitions, because warehouse compute is billed. The gate contract stays the same:
  `dq_runs` and `dq_incidents`, plus a publish that is skipped, never partial.
- `dq_runs.blocked` and mart freshness page the on-call engineer directly.
