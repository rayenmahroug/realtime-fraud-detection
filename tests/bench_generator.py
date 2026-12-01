"""Micro-benchmark du GENERATEUR seul (pas de la plateforme).

Les chiffres de debit / latence de bout en bout (a mettre sur le CV) se lisent dans Grafana
(dashboard "Fraud pipeline") ou Prometheus : fraud_tx_processed_total et fraud_e2e_latency_seconds,
une fois le pipeline complet lance (`make up`). Voir README, section Benchmarks.
"""
import random
import time
from datetime import datetime, timezone

import numpy as np

from ingestion.generator import Customer, make_transaction

if __name__ == "__main__":
    rng, nprng = random.Random(0), np.random.default_rng(0)
    customers = [Customer(i, rng) for i in range(1000)]
    n = 50_000
    t0 = time.perf_counter()
    for _ in range(n):
        make_transaction(rng.choice(customers), datetime.now(timezone.utc), rng, nprng)
    dt = time.perf_counter() - t0
    print(f"generateur : {n / dt:,.0f} transactions/s (un coeur) - plafond de la source, pas du pipeline")
