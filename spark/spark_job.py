"""PySpark entry point sketch, sized from the same plan.

Not run by the local tests (PySpark is a cluster dependency). It shows
how executor sizing follows the planner's numbers instead of being
hard-coded per job: pass the planned parallelism and per-pod memory in
as arguments when the Job is created.
"""
import sys


def build_spark(app_name: str, executor_instances: int, executor_memory: str):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.executor.instances", str(executor_instances))
        .config("spark.executor.memory", executor_memory)
        .config("spark.sql.shuffle.partitions", str(executor_instances * 4))
        .getOrCreate()
    )


def main(argv: list[str]) -> int:
    instances = int(argv[1]) if len(argv) > 1 else 4
    memory = argv[2] if len(argv) > 2 else "1g"
    spark = build_spark("daily-orders-etl", instances, memory)
    try:
        # A real job would read, validate, quarantine, and write here,
        # reusing the rules in k8s_data_pipelines.pipeline.
        print(f"spark ready: executors={instances} memory={memory}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
