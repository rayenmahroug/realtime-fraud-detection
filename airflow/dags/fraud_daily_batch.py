"""DAG quotidien : qualite Silver -> Gold -> profils Redis -> maintenance Delta.

Chaque tache s'execute dans l'image `fraud-batch` (Spark + deltalake + GE) via DockerOperator.
"""
import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator

from airflow import DAG

ENV = {
    "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
    "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
    "S3_ENDPOINT": "http://minio:9000",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    "REDIS_URL": "redis://redis:6379/0",
}
SPARK_SUBMIT = (
    "spark-submit --packages "
    "io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4 "
)


def task(task_id: str, command: str) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image="fraud-batch:latest",
        command=command,
        environment=ENV,
        network_mode="fraud-platform_default",
        docker_url="unix://var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
    )


with DAG(
    dag_id="fraud_daily_batch",
    description="Qualite Silver -> Gold -> OPTIMIZE/VACUUM",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["fraud", "batch"],
) as dag:
    quality = task("quality_checks_silver", "python /app/batch/quality_checks.py")
    gold = task("silver_to_gold", SPARK_SUBMIT + "/app/batch/silver_to_gold.py")
    profiles = task("profiles_to_redis", "python /app/batch/profiles_to_redis.py")
    optimize = task("optimize_tables", SPARK_SUBMIT + "/app/batch/optimize_tables.py")

    quality >> gold >> profiles >> optimize
