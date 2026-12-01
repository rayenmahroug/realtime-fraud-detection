import random
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from ingestion.generator import COUNTRIES, Customer, make_transaction

T0 = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)


def tx(customer="C000001", amount=50.0, country="TN", t=T0, category="grocery", channel="pos", tid=None):
    """Transaction de test deterministe."""
    lat, lon = COUNTRIES[country]
    return {
        "transaction_id": tid or f"t-{random.random()}",
        "customer_id": customer, "merchant_id": "M00001", "merchant_category": category,
        "amount": amount, "currency": "EUR", "country": country, "lat": lat, "lon": lon,
        "channel": channel, "event_time": t.isoformat(),
    }


@pytest.fixture
def make_tx():
    return tx


@pytest.fixture
def synthetic_df():
    """Jeu de donnees simule avec les memes fraudes que le generateur (features calculees via pandas)."""
    import pandas as pd

    from common.feature_spec import FEATURE_COLUMNS
    from common.pandas_features import build_features

    rng = random.Random(7)
    nprng = np.random.default_rng(7)
    customers = [Customer(i, rng) for i in range(150)]
    rows, hist = [], {}
    now = T0
    for i in range(6000):
        now += timedelta(seconds=rng.uniform(1, 30))
        c = rng.choice(customers)
        ftype = rng.choice(["HIGH_AMOUNT", "IMPOSSIBLE_TRAVEL"]) if rng.random() < 0.04 else None
        t = make_transaction(c, now, nprng=nprng, rng=rng, fraud_type=ftype)
        h = hist.setdefault(c.id, [])
        h.append(t)
        f = build_features(pd.DataFrame(h[-30:]))
        rows.append({**{k: f[k] for k in FEATURE_COLUMNS}, "event_time": t["event_time"], "is_fraud": t["is_fraud"]})
    return pd.DataFrame(rows)
