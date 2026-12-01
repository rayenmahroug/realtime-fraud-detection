"""DAG hebdomadaire : reentrainement du modele, suivi MLflow, promotion du champion.

Le champion n'est remplace que si l'AUC-PR du candidat est meilleure (voir ml/train.py).
Le job de streaming recharge le modele au redemarrage (MODEL_URI=models:/fraud-model@champion).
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
    "MLFLOW_S3_ENDPOINT_URL": "http://minio:9000",
}

with DAG(
    dag_id="fraud_model_retrain",
    description="Entrainement XGBoost + MLflow + promotion du champion",
    schedule="@weekly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["fraud", "ml"],
) as dag:
    DockerOperator(
        task_id="train_and_promote",
        image="fraud-batch:latest",
        command="python /app/ml/train.py",
        environment=ENV,
        network_mode="fraud-platform_default",
        docker_url="unix://var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
    )
