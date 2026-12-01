.PHONY: help env up up-core up-streaming up-ml up-serving up-monitoring down logs test lint demo train bench

help:
	@echo "make env            - cree .env depuis .env.example"
	@echo "make up-core        - Kafka, MinIO, Postgres, generateur"
	@echo "make up-streaming   - + Spark Structured Streaming"
	@echo "make up-ml          - + MLflow, Airflow"
	@echo "make up-serving     - + Redis, ES, API, agent, chatbot"
	@echo "make up-monitoring  - + Prometheus, Grafana"
	@echo "make up             - tout demarrer (16 Go RAM conseilles)"
	@echo "make demo           - ouvre les URLs utiles"
	@echo "make test / lint    - tests et lint"

env:
	@test -f .env || cp .env.example .env && echo ".env pret"

up-core: env
	docker compose --profile core up -d --build
up-streaming: env
	docker compose --profile streaming up -d --build
up-ml: env
	docker compose --profile ml up -d --build
up-serving: env
	docker compose --profile serving up -d --build
up-monitoring: env
	docker compose --profile monitoring up -d
up: env
	docker compose --profile all up -d --build

down:
	docker compose --profile all down

logs:
	docker compose logs -f --tail=100

train:
	docker compose exec spark-batch python /app/../ml/train.py || python ml/train.py

test:
	pip install -q -r requirements-dev.txt
	pytest -q

lint:
	pip install -q ruff
	ruff check .

bench:
	python tests/bench_generator.py

demo:
	@echo "Chatbot   : http://localhost:8501"
	@echo "API docs  : http://localhost:8000/docs"
	@echo "Grafana   : http://localhost:3000"
	@echo "MLflow    : http://localhost:5000"
	@echo "Airflow   : http://localhost:8080"
	@echo "MinIO     : http://localhost:9001"
