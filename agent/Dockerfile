# Contexte de build = racine du depot
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir --default-timeout=600 --retries 10 fastapi==0.111.0 "uvicorn[standard]==0.30.1" httpx==0.27.0 \
    pydantic==2.7.4 anthropic>=0.40
COPY agent /app/agent
ENV PYTHONPATH=/app
EXPOSE 8001
CMD ["uvicorn", "agent.main:app", "--host", "0.0.0.0", "--port", "8001"]
