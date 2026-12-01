#!/usr/bin/env python3
"""Correctif v3 (a lancer a la RACINE du depot, apres patch_v2.py) :  python3 patch_v3.py

  1. Generateur : `enable_idempotence` n'existe pas dans kafka-python -> le conteneur plantait
     des le demarrage (aucune transaction n'arrivait dans Kafka). Remplace par `retries=5`.
  2. Images Spark (streaming + batch) : l'image apache/spark:3.5.1-python3 embarque Python 3.8,
     trop ancien (scikit-learn 1.4, pandas 2.1, great-expectations 1.x, syntaxe `X | None`).
     Nouvelle base python:3.11-slim + Java + pyspark 3.5.1 (meme Python 3.11 que l'API :
     le modele ML est ainsi charge avec des versions identiques partout).
  3. `spark-submit` est maintenant dans le PATH (et non plus /opt/spark/bin/).
Idempotent : relancable sans risque.
"""
import pathlib
import sys

root = pathlib.Path.cwd()
if not (root / "docker-compose.yml").exists():
    sys.exit("docker-compose.yml introuvable : lance ce script depuis la racine du projet.")

changes = []


def write_if_changed(path, new, label):
    p = root / path
    if not p.exists():
        print(f"  ! {path} introuvable, ignore")
        return
    if p.read_text() != new:
        p.write_text(new)
        changes.append(label)


def replace_in(path, old, new, label):
    p = root / path
    if not p.exists():
        return
    t = p.read_text()
    if old in t:
        p.write_text(t.replace(old, new))
        changes.append(label)


# 1) generateur
replace_in("ingestion/generator.py", "enable_idempotence=True,", "retries=5,",
           "ingestion/generator.py (producteur Kafka)")

# 2) images Spark
JAVA = (
    "RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \\\n"
    "    && rm -rf /var/lib/apt/lists/*\n"
)
PIP = "RUN pip install --no-cache-dir --default-timeout=600 --retries 10 "

write_if_changed("streaming/Dockerfile", (
    "FROM python:3.11-slim\n" + JAVA + PIP + "pyspark==3.5.1 delta-spark==3.2.0 prometheus-client==0.20.0 \\\n"
    "    mlflow==2.14.1 scikit-learn==1.4.2 xgboost-cpu==2.1.4 pandas==2.1.4 numpy==1.26.4 \\\n"
    "    pyarrow==15.0.2 boto3==1.34.131\n"
    "ENV PYTHONPATH=/app\nWORKDIR /app\nEXPOSE 8000\n"), "streaming/Dockerfile (Python 3.11 + Java + pyspark)")

write_if_changed("batch/Dockerfile", (
    "FROM python:3.11-slim\n" + JAVA + PIP + "pyspark==3.5.1 delta-spark==3.2.0 deltalake==0.18.2 mlflow==2.14.1 \\\n"
    "    scikit-learn==1.4.2 xgboost-cpu==2.1.4 pandas==2.1.4 numpy==1.26.4 pyarrow==15.0.2 \\\n"
    "    boto3==1.34.131 great-expectations==1.0.5 redis==5.0.7\n"
    "# Le code est copie dans l'image (contexte = racine du depot) pour que Airflow\n"
    "# puisse lancer les jobs avec DockerOperator sans connaitre les chemins de l'hote.\n"
    "COPY batch /app/batch\nCOPY common /app/common\nCOPY ml /app/ml\n"
    "ENV PYTHONPATH=/app\nWORKDIR /app\n"), "batch/Dockerfile (Python 3.11 + Java + pyspark)")

# 3) chemin de spark-submit
replace_in("docker-compose.yml", "/opt/spark/bin/spark-submit", "spark-submit", "docker-compose.yml (spark-submit)")
replace_in("airflow/dags/fraud_daily_batch.py", "/opt/spark/bin/spark-submit", "spark-submit",
           "airflow/dags/fraud_daily_batch.py (spark-submit)")

print("Modifications :" if changes else "Rien a modifier (deja a jour).")
for c in changes:
    print("  -", c)