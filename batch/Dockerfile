FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir --default-timeout=600 --retries 10 pyspark==3.5.1 delta-spark==3.2.0 deltalake==0.18.2 mlflow==2.14.1 \
    scikit-learn==1.4.2 xgboost-cpu==2.1.4 pandas==2.1.4 numpy==1.26.4 pyarrow==15.0.2 \
    boto3==1.34.131 great-expectations==1.0.5 redis==5.0.7
# Le code est copie dans l'image (contexte = racine du depot) pour que Airflow
# puisse lancer les jobs avec DockerOperator sans connaitre les chemins de l'hote.
COPY batch /app/batch
COPY common /app/common
COPY ml /app/ml
ENV PYTHONPATH=/app
WORKDIR /app
