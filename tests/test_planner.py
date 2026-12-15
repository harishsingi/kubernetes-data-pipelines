import json
from pathlib import Path

import pytest

from k8s_data_pipelines.config import load_config
from k8s_data_pipelines.manifests import render_all, render_hpa, render_job
from k8s_data_pipelines.pipeline import run_pipeline, validate_record
from k8s_data_pipelines.planner import plan_cluster, plan_job, validate_plan

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "config" / "pipelines.json"
WORKLOAD = ROOT / "examples" / "workload.json"


def cfg():
    return load_config(CONFIG)


def test_config_loads_and_validates():
    c = cfg()
    assert c.namespace == "data-pipelines"
    assert [j.name for j in c.jobs] == ["daily-orders-etl", "weekly-rollup"]


def test_parallelism_scales_with_rows_and_is_capped():
    c = cfg()
    daily = plan_job(c, c.jobs[0])
    assert daily.parallelism == 5  # ceil(85000 / 20000)
    weekly = plan_job(c, c.jobs[1])
    assert weekly.parallelism == 8  # ceil(240000 / 20000) = 12, capped at 8


def test_limits_are_above_requests():
    plan = plan_cluster(cfg())
    assert validate_plan(plan) == []
    for job in plan.jobs:
        assert job.cpu_limit_millicores > job.cpu_request_millicores
        assert job.memory_limit_mb > job.memory_request_mb


def test_hpa_recommendation_inside_window():
    plan = plan_cluster(cfg())
    assert plan.hpa.min_replicas <= plan.hpa.recommended_replicas <= plan.hpa.max_replicas
    assert plan.hpa.recommended_replicas == 6  # busiest parallelism 8, clamped to max 6


def test_job_manifest_contains_resources_and_deadline():
    c = cfg()
    plan = plan_cluster(c)
    text = render_job(c, c.jobs[0], plan.jobs[0])
    assert "kind: Job" in text
    assert "backoffLimit: 2" in text
    assert "activeDeadlineSeconds: 3600" in text
    assert 'cpu: "' in text and 'memory: "' in text
    assert "restartPolicy: Never" in text


def test_hpa_manifest_contains_both_metrics():
    c = cfg()
    plan = plan_cluster(c)
    text = render_hpa(c, plan, plan.jobs[0].name)
    assert "kind: HorizontalPodAutoscaler" in text
    assert "averageUtilization: 70" in text
    assert "averageUtilization: 80" in text


def test_render_all_is_multi_document():
    c = cfg()
    text = render_all(c, plan_cluster(c))
    assert text.count("kind: Job") == 2
    assert text.count("kind: HorizontalPodAutoscaler") == 1


def test_pipeline_aggregates_clean_rows():
    payload = json.loads(WORKLOAD.read_text())
    result = run_pipeline(payload["records"])
    books = [r for r in result["daily_totals"] if r["category"] == "books"][0]
    assert books["total_amount"] == 60.0
    assert books["record_count"] == 2
    assert result["clean_count"] == 4


def test_pipeline_quarantines_bad_rows_with_reasons():
    payload = json.loads(WORKLOAD.read_text())
    result = run_pipeline(payload["records"])
    reasons = {q["reason"] for q in result["quarantine"]}
    assert reasons == {"negative_amount", "missing_record_id", "invalid_event_date"}
    assert result["quarantine_count"] == 3


def test_validate_record_rejects_bool_amount():
    record = {"record_id": "x", "event_date": "2026-01-05", "category": "books", "amount": True}
    assert validate_record(record) == "invalid_amount"


def test_invalid_hpa_config_is_rejected(tmp_path):
    raw = json.loads(CONFIG.read_text())
    raw["hpa"]["max_replicas"] = 0
    path = tmp_path / "bad.json"
    path.write_text(json.dumps(raw))
    with pytest.raises(ValueError):
        load_config(path)
