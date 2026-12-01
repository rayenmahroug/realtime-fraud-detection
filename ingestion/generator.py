"""Generateur de transactions bancaires simulees -> Kafka (topic `transactions`).

Injecte 3 types de fraudes realistes :
  - HIGH_AMOUNT       : montant tres superieur a la normale du client
  - VELOCITY          : rafale de transactions en quelques secondes
  - IMPOSSIBLE_TRAVEL : paiement dans un pays lointain juste apres un autre
Quelques messages invalides sont aussi emis (pour la Dead Letter Queue).
"""
from __future__ import annotations

import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np

# Valeurs dupliquees depuis common/feature_spec.py (le conteneur est isole du depot)
COUNTRIES = {
    "TN": (36.80, 10.18), "FR": (48.85, 2.35), "DE": (52.52, 13.40), "IT": (41.90, 12.50),
    "US": (38.90, -77.04), "CN": (39.90, 116.40), "AE": (25.20, 55.27), "BR": (-15.78, -47.93),
}
CATEGORIES = ["grocery", "fuel", "restaurant", "utilities", "electronics", "travel", "luxury", "gambling", "crypto"]
CHANNELS = ["pos", "online", "atm", "mobile"]
# (moyenne, sigma) du log-montant par categorie
CATEGORY_AMOUNT = {
    "grocery": (3.5, 0.5), "fuel": (3.8, 0.3), "restaurant": (3.4, 0.5), "utilities": (4.2, 0.4),
    "electronics": (5.0, 0.7), "travel": (5.3, 0.7), "luxury": (5.6, 0.7), "gambling": (3.9, 0.8),
    "crypto": (4.8, 0.9),
}
CATEGORY_WEIGHTS = [0.28, 0.14, 0.2, 0.1, 0.08, 0.06, 0.03, 0.05, 0.06]


class Customer:
    def __init__(self, idx: int, rng: random.Random):
        self.id = f"C{idx:06d}"
        self.home = rng.choices(list(COUNTRIES), weights=[40, 20, 10, 8, 6, 5, 6, 5])[0]
        self.scale = rng.uniform(0.7, 1.6)
        self.last_country = self.home
        self.last_time = datetime.now(timezone.utc)


def _jitter(country: str, rng: random.Random):
    lat, lon = COUNTRIES[country]
    return lat + rng.uniform(-0.3, 0.3), lon + rng.uniform(-0.3, 0.3)


def make_transaction(customer: Customer, now: datetime, rng: random.Random, nprng, fraud_type: str | None = None) -> dict:
    """Construit UNE transaction (pure, testable)."""
    category = rng.choices(CATEGORIES, weights=CATEGORY_WEIGHTS)[0]
    mu, sigma = CATEGORY_AMOUNT[category]
    amount = float(np.round(nprng.lognormal(mu, sigma) * customer.scale, 2))
    country = customer.home if rng.random() < 0.93 else rng.choice(list(COUNTRIES))
    channel = rng.choices(CHANNELS, weights=[0.5, 0.25, 0.1, 0.15])[0]

    if fraud_type == "HIGH_AMOUNT":
        amount = float(np.round(amount * rng.uniform(10, 40) + 300, 2))
        category = rng.choice(["electronics", "luxury", "crypto", "gambling"])
        channel = "online"
    elif fraud_type == "IMPOSSIBLE_TRAVEL":
        far = [c for c in COUNTRIES if c != customer.last_country and c != customer.home]
        country = rng.choice(far)
        now = customer.last_time + timedelta(minutes=rng.randint(2, 20))
        channel = rng.choice(["online", "pos"])
    elif fraud_type == "VELOCITY":
        amount = float(np.round(rng.uniform(20, 120), 2))
        channel = "online"

    lat, lon = _jitter(country, rng)
    customer.last_country = country
    customer.last_time = now
    return {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": customer.id,
        "merchant_id": f"M{rng.randint(1, 5000):05d}",
        "merchant_category": category,
        "amount": amount,
        "currency": "EUR",
        "country": country,
        "lat": round(lat, 5),
        "lon": round(lon, 5),
        "channel": channel,
        "event_time": now.isoformat(),
        "is_fraud": int(fraud_type is not None),
        "fraud_type": fraud_type,
    }


def run():
    from kafka import KafkaProducer  # import tardif : absent des tests

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
    eps = int(os.getenv("EVENTS_PER_SEC", "200"))
    fraud_rate = float(os.getenv("FRAUD_RATE", "0.02"))
    n_customers = int(os.getenv("N_CUSTOMERS", "5000"))
    topic = os.getenv("TOPIC", "transactions")

    rng = random.Random(42)
    nprng = np.random.default_rng(42)
    customers = [Customer(i, rng) for i in range(n_customers)]
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode(),
        linger_ms=20,
        batch_size=64 * 1024,
        acks="all",
        retries=5,
    )
    print(f"[generator] {eps} evt/s -> {bootstrap}/{topic} (fraud_rate={fraud_rate})", flush=True)

    sent = 0
    t0 = time.time()
    while True:
        tick = time.time()
        for _ in range(eps):
            c = rng.choice(customers)
            now = datetime.now(timezone.utc)
            r = rng.random()
            if r < fraud_rate:
                ftype = rng.choice(["HIGH_AMOUNT", "VELOCITY", "IMPOSSIBLE_TRAVEL"])
                if ftype == "VELOCITY":
                    for _ in range(rng.randint(7, 12)):
                        producer.send(topic, key=c.id, value=make_transaction(c, datetime.now(timezone.utc), rng, nprng, ftype))
                        sent += 1
                    continue
                tx = make_transaction(c, now, rng, nprng, ftype)
            elif r > 0.9995:
                # message invalide volontaire -> Dead Letter Queue
                producer.send(topic, key=c.id, value={"transaction_id": None, "garbage": True})
                continue
            else:
                tx = make_transaction(c, now, rng, nprng)
            producer.send(topic, key=c.id, value=tx)
            sent += 1
        if sent and int(time.time() - t0) % 10 == 0:
            print(f"[generator] {sent} messages envoyes", flush=True)
        time.sleep(max(0.0, 1.0 - (time.time() - tick)))


if __name__ == "__main__":
    run()
