"""Typed config loading and validation. Thresholds live in JSON, not code."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class HpaConfig:
    min_replicas: int = 1
    max_replicas: int = 6
    target_cpu_percent: int = 70
    target_memory_percent: int = 80

    def validate(self) -> None:
        if self.min_replicas < 1:
            raise ValueError("hpa.min_replicas must be >= 1")
        if self.max_replicas < self.min_replicas:
            raise ValueError("hpa.max_replicas must be >= min_replicas")
        for name, value in (
            ("target_cpu_percent", self.target_cpu_percent),
            ("target_memory_percent", self.target_memory_percent),
        ):
            if not 1 <= value <= 100:
                raise ValueError(f"hpa.{name} must be between 1 and 100")


@dataclass(frozen=True)
class JobConfig:
    name: str
    command: list[str]
    rows_per_day: int
    base_cpu_millicores: int = 250
    base_memory_mb: int = 512
    cpu_millicores_per_10k_rows: int = 100
    memory_mb_per_10k_rows: int = 96
    backoff_limit: int = 2
    active_deadline_seconds: int = 3600

    def validate(self) -> None:
        if not self.name or not self.name.replace("-", "").isalnum():
            raise ValueError("job name must be a simple DNS-style name")
        if not self.command:
            raise ValueError(f"job {self.name}: command must not be empty")
        if self.rows_per_day < 0:
            raise ValueError(f"job {self.name}: rows_per_day must be >= 0")
        if self.backoff_limit < 0:
            raise ValueError(f"job {self.name}: backoff_limit must be >= 0")
        if self.active_deadline_seconds <= 0:
            raise ValueError(f"job {self.name}: active_deadline_seconds must be > 0")


@dataclass(frozen=True)
class ClusterConfig:
    namespace: str
    image: str
    jobs: list[JobConfig]
    rows_per_pod_target: int = 20000
    max_parallelism: int = 8
    hpa: HpaConfig = field(default_factory=HpaConfig)

    def validate(self) -> None:
        if not self.namespace:
            raise ValueError("namespace must not be empty")
        if not self.image:
            raise ValueError("image must not be empty")
        if self.rows_per_pod_target <= 0:
            raise ValueError("rows_per_pod_target must be > 0")
        if self.max_parallelism < 1:
            raise ValueError("max_parallelism must be >= 1")
        if not self.jobs:
            raise ValueError("at least one job is required")
        names = [j.name for j in self.jobs]
        if len(names) != len(set(names)):
            raise ValueError("job names must be unique")
        self.hpa.validate()
        for job in self.jobs:
            job.validate()


def load_config(path: str | Path) -> ClusterConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    hpa = HpaConfig(**raw.get("hpa", {}))
    jobs = [JobConfig(**j) for j in raw["jobs"]]
    cfg = ClusterConfig(
        namespace=raw["namespace"],
        image=raw["image"],
        jobs=jobs,
        rows_per_pod_target=raw.get("rows_per_pod_target", 20000),
        max_parallelism=raw.get("max_parallelism", 8),
        hpa=hpa,
    )
    cfg.validate()
    return cfg
