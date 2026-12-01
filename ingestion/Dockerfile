FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=600 --retries 10 -r requirements.txt
COPY generator.py .
COPY schema ./schema
CMD ["python", "generator.py"]
