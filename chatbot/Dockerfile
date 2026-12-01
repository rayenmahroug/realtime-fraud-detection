FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir --default-timeout=600 --retries 10 streamlit==1.36.0 httpx==0.27.0
COPY app.py .
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
