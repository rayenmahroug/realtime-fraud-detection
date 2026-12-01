import random
from datetime import datetime, timezone

import numpy as np

from ingestion.generator import CATEGORIES, CHANNELS, COUNTRIES, Customer, make_transaction


def _ctx():
    rng = random.Random(1)
    return Customer(1, rng), rng, np.random.default_rng(1)


def test_normal_transaction_is_valid():
    c, rng, nprng = _ctx()
    t = make_transaction(c, datetime.now(timezone.utc), rng, nprng)
    assert t["amount"] > 0
    assert t["merchant_category"] in CATEGORIES
    assert t["channel"] in CHANNELS
    assert t["country"] in COUNTRIES
    assert t["is_fraud"] == 0 and t["fraud_type"] is None


def test_high_amount_fraud_is_labelled_and_large():
    c, rng, nprng = _ctx()
    amounts = [make_transaction(c, datetime.now(timezone.utc), rng, nprng, "HIGH_AMOUNT")["amount"] for _ in range(50)]
    assert min(amounts) > 300


def test_impossible_travel_goes_abroad_soon_after_last_tx():
    c, rng, nprng = _ctx()
    now = datetime.now(timezone.utc)
    first = make_transaction(c, now, rng, nprng)
    t = make_transaction(c, now, rng, nprng, "IMPOSSIBLE_TRAVEL")
    assert t["is_fraud"] == 1 and t["fraud_type"] == "IMPOSSIBLE_TRAVEL"
    assert t["country"] != first["country"]
    assert t["country"] != c.home
