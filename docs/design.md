# Design

## Planning maths

For each job, parallelism is `ceil(rows_per_day / rows_per_pod_target)`,
capped at `max_parallelism`. Per-pod CPU and memory are the configured
base plus `rows_per_pod / 10000 * per_10k_cost`, rounded up to a 50m CPU
step and a 128 MiB memory step. Limits are 2.0x the CPU request and
1.5x the memory request, rounded the same way, so the request/limit
relationship is visible and consistent across jobs.

## Guardrails

`validate_plan` fails a plan when a limit is below its request, when
parallelism is below 1, or when the HPA recommendation falls outside
the configured replica window. Config validation separately rejects an
HPA window with max below min, utilisation targets outside 1-100,
duplicate job names, and non-positive deadlines.

## HPA plan

The recommended replica count is the busiest job's parallelism clamped
to the HPA window. That is a starting point for a reviewer, not an
autoscaling promise: real scaling still depends on the metrics server
and on whether the workload is CPU-bound at all.

## Jobs versus Deployments

Batch ETL is modelled as Jobs (run to completion, `restartPolicy:
Never`, explicit `activeDeadlineSeconds`), while the HPA example
targets a Deployment, which is the shape a long-running ingestion
service would take. Keeping both in one repo makes the distinction
explicit instead of autoscaling a batch Job by mistake.

## Local runner

`pipeline.py` is the code the container runs. It validates each record,
quarantines bad rows with a machine-readable reason, and aggregates
clean rows by date and category. It uses only the standard library so
the local demo and the pod run the same logic.
