# Contexte de build = racine du depot (acces a common/ et ml/explain.py)
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir --default-timeout=600 --retries 10 fastapi==0.111.0 "uvicorn[standard]==0.30.1" redis==5.0.7 \
    pandas==2.1.4 numpy==1.26.4 scikit-learn==1.4.2 xgboost-cpu==2.1.4 \
    mlflow-skinny==2.14.1 cloudpickle boto3==1.34.131 kafka-python-ng==2.2.2 httpx==0.27.0
COPY api /app/api
COPY common /app/common
COPY ml/explain.py /app/ml/explain.py
ENV PYTHONPATH=/app
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
