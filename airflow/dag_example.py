"""Airflow DAG sketch: one Kubernetes pod per ETL step.

This file is an orchestration example for a real Airflow deployment.
It is not imported by the local runner or the tests, so the package
stays dependency-light. In a real deployment each task runs in its own
pod, so Airflow retries a single failed step instead of the whole run.
"""
try:
    from airflow import DAG
    from airflow.providers.cncf.kubernetes.operators.pod import (
        KubernetesPodOperator,
    )
    from airflow.utils.dates import days_ago
except ImportError:  # pragma: no cover - sketch only, Airflow not installed locally
    DAG = None

if DAG is not None:
    with DAG(
        dag_id="kubernetes_data_pipelines_daily",
        schedule="@daily",
        start_date=days_ago(1),
        catchup=False,
        tags=["data-pipeline", "kubernetes"],
    ) as dag:
        extract = KubernetesPodOperator(
            task_id="extract",
            name="etl-extract",
            namespace="data-pipelines",
            image="registry.example.invalid/data-etl:0.1.0",
            cmds=["python", "-m", "k8s_data_pipelines", "run"],
            resources={"request_cpu": "500m", "request_memory": "512Mi",
                       "limit_cpu": "1000m", "limit_memory": "768Mi"},
            get_logs=True,
        )
        load = KubernetesPodOperator(
            task_id="load",
            name="etl-load",
            namespace="data-pipelines",
            image="registry.example.invalid/data-etl:0.1.0",
            cmds=["python", "-m", "k8s_data_pipelines", "run", "--weekly"],
            resources={"request_cpu": "500m", "request_memory": "1024Mi",
                       "limit_cpu": "1000m", "limit_memory": "1536Mi"},
            get_logs=True,
        )
        extract >> load
