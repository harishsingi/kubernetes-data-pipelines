"""Render Kubernetes manifests as text.

Manifests are rendered deterministically from a plan, with no YAML
library required, so the output can be diffed in review and applied
with kubectl in a real cluster. This module never talks to a cluster.
"""
from __future__ import annotations

from .config import ClusterConfig
from .planner import ClusterPlan, JobPlan


def _command_yaml(command: list[str], indent: str) -> str:
    return "\n".join(f'{indent}- "{part}"' for part in command)


def render_job(cfg: ClusterConfig, job_cfg, plan: JobPlan) -> str:
    command = _command_yaml(job_cfg.command, "            ")
    return f"""apiVersion: batch/v1
kind: Job
metadata:
  name: {plan.name}
  namespace: {cfg.namespace}
  labels:
    app: {plan.name}
    workload-type: data-pipeline
spec:
  parallelism: {plan.parallelism}
  completions: {plan.completions}
  backoffLimit: {plan.backoff_limit}
  activeDeadlineSeconds: {plan.active_deadline_seconds}
  template:
    metadata:
      labels:
        app: {plan.name}
    spec:
      restartPolicy: Never
      containers:
        - name: etl
          image: {cfg.image}
          command:
{command}
          resources:
            requests:
              cpu: "{plan.cpu_request_millicores}m"
              memory: "{plan.memory_request_mb}Mi"
            limits:
              cpu: "{plan.cpu_limit_millicores}m"
              memory: "{plan.memory_limit_mb}Mi"
"""


def render_hpa(cfg: ClusterConfig, plan: ClusterPlan, target_name: str) -> str:
    hpa = plan.hpa
    return f"""apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: {target_name}-hpa
  namespace: {cfg.namespace}
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: {target_name}
  minReplicas: {hpa.min_replicas}
  maxReplicas: {hpa.max_replicas}
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: {hpa.target_cpu_percent}
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: {hpa.target_memory_percent}
"""


def render_all(cfg: ClusterConfig, plan: ClusterPlan) -> str:
    by_name = {j.name: j for j in cfg.jobs}
    docs = [render_job(cfg, by_name[p.name], p) for p in plan.jobs]
    if plan.jobs:
        docs.append(render_hpa(cfg, plan, plan.jobs[0].name))
    return "---\n".join(docs)
