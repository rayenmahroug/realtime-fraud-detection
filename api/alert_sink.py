"""Consommateur Kafka : topics `alerts` + `scores` -> Redis (serving) + Elasticsearch (recherche).

Idempotent : une alerte rejouee (at-least-once) n'est ni recomptee ni reindexee deux fois.
"""
from __future__ import annotations

import json
import os

import httpx
import redis

from api.store import Store


def handle_alert(store: Store, rec: dict, es_url: str | None = None) -> bool:
    if rec.get("reasons") is None:
        rec["reasons"] = ""
    new = store.save_alert(rec)
    if new:
        store.incr("alerts")
        if es_url:
            try:
                httpx.put(f"{es_url}/alerts/_doc/{rec['transaction_id']}", json=rec, timeout=3)
            except Exception as exc:  # ES est optionnel : ne bloque jamais le flux
                print(f"[sink] ES indisponible : {exc}", flush=True)
    return new


def handle_score(store: Store, rec: dict) -> None:
    store.incr("scored")
    store.add_customer_score(rec)


def main():
    from kafka import KafkaConsumer

    store = Store(redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0")))
    es_url = os.getenv("ES_URL")
    consumer = KafkaConsumer(
        "alerts", "scores",
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        group_id="alert-sink",
        value_deserializer=lambda b: json.loads(b.decode()),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    print("[sink] en ecoute sur alerts + scores", flush=True)
    for msg in consumer:
        if msg.topic == "alerts":
            handle_alert(store, msg.value, es_url)
        else:
            handle_score(store, msg.value)


if __name__ == "__main__":
    main()
