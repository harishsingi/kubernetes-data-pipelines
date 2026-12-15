# Kubernetes Data Pipelines

A small, dependency-light toolkit for running containerised Python and
PySpark-style ETL as Kubernetes Jobs, with resource and autoscaling
plans derived from the workload instead of guessed in a manifest, an
Airflow orchestration sketch, and a validated local runner that uses
exactly the code a pod would run.

Built from production data-platform practice: containerised ETL
workloads scheduled on Kubernetes, CPU and memory requests tuned from
observed load rather than defaults, horizontal scaling for bursty
ingestion, and orchestration that retries a failed partition instead of
restarting a whole day's load.

## Pipeline at a glance

```
workload profile -> planner -> Job plan + HPA plan -> rendered manifests -> kubectl apply
synthetic records -> validation -> quarantine (with reasons) -> daily totals
```

## What it does

- **Workload-driven planning** — parallelism, CPU and memory requests
  are computed from rows per day and a per-10k-row cost in config,
  rounded to explicit steps, with limits set above requests for burst
  room.
- **Guardrails** — a plan is checked before it is rendered: limits must
  cover requests, parallelism must be positive, and the HPA
  recommendation must sit inside the configured min/max window.
- **Manifest rendering** — deterministic `batch/v1` Job and
  `autoscaling/v2` HorizontalPodAutoscaler YAML rendered as text, so a
  plan can be diffed in review with no cluster and no YAML library.
- **HPA planning** — CPU and memory utilisation targets from config,
  with a recommended replica count clamped to the HPA window.
- **Orchestration sketch** — an Airflow DAG example that launches each
  ETL step as its own pod, so a failure retries one step, not the run.
- **Spark sketch** — a PySpark job entry point showing how executor
  sizing follows the same plan instead of hard-coded numbers.
- **Validated local ETL** — the container's job code: validation,
  quarantine with reasons, and daily totals by category, runnable
  locally with the standard library only.

## Quick start

```bash
pip install -e .
python -m k8s_data_pipelines plan --config config/pipelines.json
python -m k8s_data_pipelines manifest --config config/pipelines.json
python -m k8s_data_pipelines run --input examples/workload.json
pytest -q
```

## Layout

```
config/pipelines.json            namespace, image, jobs, HPA targets (no code changes to tune)
examples/workload.json           synthetic workload with clean and bad rows
src/k8s_data_pipelines/
  config.py                      typed config loading and validation
  planner.py                     parallelism, resource and HPA planning, guardrails
  manifests.py                   deterministic Job and HPA YAML rendering
  pipeline.py                    validation, quarantine, daily aggregation
  cli.py                         plan / manifest / run entry point
k8s/                             static template notes for reviewers
airflow/dag_example.py           Airflow DAG launching one pod per ETL step
spark/spark_job.py               PySpark entry point sketch sized from the plan
tests/                           pytest suite (11 tests)
docs/design.md                   planning maths, guardrails, scaling notes
```

## Design choices

- **Plan before manifest.** A manifest is an output, not the source of
  truth. Review the plan numbers first, then the YAML they produce.
- **Requests are earned, limits are headroom.** Requests come from the
  workload profile; limits are a fixed factor above requests, never an
  unrelated round number.
- **Retry the step, not the day.** `backoffLimit` and one pod per
  Airflow task keep a transient failure cheap.
- **No cluster required to review.** Planning, rendering, and the ETL
  itself all run locally; only `kubectl apply` needs a cluster, and it
  is deliberately not automated here.

Synthetic data only. No real datasets, credentials, or proprietary code.
