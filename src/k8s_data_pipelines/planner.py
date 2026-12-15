"""Resource and autoscaling planning.

The planner turns a workload profile (rows per day and per-row cost)
into pod parallelism, CPU/memory requests and limits, and an HPA plan.
Requests are what the scheduler reserves; limits are set above requests
so a pod has burst room without starving neighbours. All rounding is
explicit so a plan is reproducible from config alone.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from .config import ClusterConfig, JobConfig

CPU_STEP_M = 50
MEMORY_STEP_MB = 128
LIMIT_CPU_FACTOR = 2.0
LIMIT_MEMORY_FACTOR = 1.5


def _round_up(value: float, step: int) -> int:
    return int(math.ceil(value / step) * step)


@dataclass(frozen=True)
class JobPlan:
    name: str
    parallelism: int
    completions: int
    cpu_request_millicores: int
    cpu_limit_millicores: int
    memory_request_mb: int
    memory_limit_mb: int
    backoff_limit: int
    active_deadline_seconds: int


@dataclass(frozen=True)
class HpaPlan:
    min_replicas: int
    max_replicas: int
    target_cpu_percent: int
    target_memory_percent: int
    recommended_replicas: int


@dataclass(frozen=True)
class ClusterPlan:
    namespace: str
    image: str
    jobs: list[JobPlan]
    hpa: HpaPlan


def plan_job(cfg: ClusterConfig, job: JobConfig) -> JobPlan:
    if job.rows_per_day == 0:
        parallelism = 1
    else:
        parallelism = min(
            cfg.max_parallelism,
            max(1, math.ceil(job.rows_per_day / cfg.rows_per_pod_target)),
        )
    rows_per_pod = job.rows_per_day / parallelism if parallelism else job.rows_per_day
    cpu = job.base_cpu_millicores + rows_per_pod / 10000 * job.cpu_millicores_per_10k_rows
    mem = job.base_memory_mb + rows_per_pod / 10000 * job.memory_mb_per_10k_rows
    cpu_req = _round_up(cpu, CPU_STEP_M)
    mem_req = _round_up(mem, MEMORY_STEP_MB)
    return JobPlan(
        name=job.name,
        parallelism=parallelism,
        completions=parallelism,
        cpu_request_millicores=cpu_req,
        cpu_limit_millicores=_round_up(cpu_req * LIMIT_CPU_FACTOR, CPU_STEP_M),
        memory_request_mb=mem_req,
        memory_limit_mb=_round_up(mem_req * LIMIT_MEMORY_FACTOR, MEMORY_STEP_MB),
        backoff_limit=job.backoff_limit,
        active_deadline_seconds=job.active_deadline_seconds,
    )


def plan_hpa(cfg: ClusterConfig, plans: list[JobPlan]) -> HpaPlan:
    # Recommend enough replicas to cover the busiest job's parallelism,
    # clamped to the configured HPA window.
    busiest = max((p.parallelism for p in plans), default=cfg.hpa.min_replicas)
    recommended = min(cfg.hpa.max_replicas, max(cfg.hpa.min_replicas, busiest))
    return HpaPlan(
        min_replicas=cfg.hpa.min_replicas,
        max_replicas=cfg.hpa.max_replicas,
        target_cpu_percent=cfg.hpa.target_cpu_percent,
        target_memory_percent=cfg.hpa.target_memory_percent,
        recommended_replicas=recommended,
    )


def plan_cluster(cfg: ClusterConfig) -> ClusterPlan:
    cfg.validate()
    plans = [plan_job(cfg, job) for job in cfg.jobs]
    return ClusterPlan(
        namespace=cfg.namespace, image=cfg.image, jobs=plans, hpa=plan_hpa(cfg, plans)
    )


def validate_plan(plan: ClusterPlan) -> list[str]:
    """Guardrails a reviewer would check before applying a manifest."""
    problems: list[str] = []
    for job in plan.jobs:
        if job.cpu_limit_millicores < job.cpu_request_millicores:
            problems.append(f"{job.name}: cpu limit below request")
        if job.memory_limit_mb < job.memory_request_mb:
            problems.append(f"{job.name}: memory limit below request")
        if job.parallelism < 1:
            problems.append(f"{job.name}: parallelism must be >= 1")
    if plan.hpa.max_replicas < plan.hpa.min_replicas:
        problems.append("hpa: max_replicas below min_replicas")
    if plan.hpa.recommended_replicas > plan.hpa.max_replicas:
        problems.append("hpa: recommended replicas above max_replicas")
    return problems
