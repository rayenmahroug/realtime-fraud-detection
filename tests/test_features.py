from datetime import timedelta

import pandas as pd

from common.feature_spec import FEATURE_COLUMNS, haversine_km
from common.pandas_features import apply_rules, build_features, combine, is_alert
from tests.conftest import T0, tx


def test_haversine_paris_tunis():
    # ~1450 km
    d = haversine_km(48.85, 2.35, 36.80, 10.18)
    assert 1400 < d < 1500


def test_feature_columns_present():
    f = build_features(pd.DataFrame([tx()]))
    for c in FEATURE_COLUMNS:
        assert c in f


def test_normal_transaction_no_rule_fires():
    hist = [tx(t=T0 - timedelta(hours=h), amount=50) for h in (5, 3, 1)] + [tx(t=T0, amount=55)]
    r = apply_rules(build_features(pd.DataFrame(hist), avg_amount=50))
    assert r["rule_score"] == 0 and r["reasons"] == []


def test_high_amount_rule():
    hist = [tx(t=T0 - timedelta(hours=1), amount=40), tx(t=T0, amount=900, category="luxury")]
    r = apply_rules(build_features(pd.DataFrame(hist), avg_amount=45))
    assert "HIGH_AMOUNT" in r["reasons"]
    assert is_alert(r["rule_score"])


def test_small_amount_is_not_flagged_even_if_ratio_high():
    # ratio eleve mais montant sous le plancher : pas d'alerte (evite le bruit)
    r = apply_rules(build_features(pd.DataFrame([tx(amount=100)]), avg_amount=5))
    assert "HIGH_AMOUNT" not in r["reasons"]


def test_velocity_rule():
    hist = [tx(t=T0 + timedelta(seconds=10 * i), amount=30) for i in range(7)]
    f = build_features(pd.DataFrame(hist), avg_amount=40)
    assert f["tx_count_5m"] == 7
    assert "HIGH_VELOCITY" in apply_rules(f)["reasons"]


def test_velocity_window_excludes_old_transactions():
    hist = [tx(t=T0 - timedelta(minutes=20 + i)) for i in range(7)] + [tx(t=T0)]
    assert build_features(pd.DataFrame(hist))["tx_count_5m"] == 1


def test_impossible_travel_rule():
    hist = [tx(country="TN", t=T0), tx(country="US", t=T0 + timedelta(minutes=10))]
    f = build_features(pd.DataFrame(hist), avg_amount=60)
    assert f["geo_speed_kmh"] > 900
    assert "IMPOSSIBLE_TRAVEL" in apply_rules(f)["reasons"]


def test_plausible_travel_not_flagged():
    hist = [tx(country="TN", t=T0), tx(country="FR", t=T0 + timedelta(hours=10))]
    assert "IMPOSSIBLE_TRAVEL" not in apply_rules(build_features(pd.DataFrame(hist)))["reasons"]


def test_combine_keeps_strong_rule_over_weak_ml():
    assert combine(0.6, 0.1) == 0.6
    assert combine(0.0, 0.9) == 0.9
    assert combine(0.5, None) == 0.5


def test_out_of_order_history_is_sorted():
    hist = [tx(t=T0 + timedelta(minutes=10), country="US"), tx(t=T0, country="TN")]
    f = build_features(pd.DataFrame(hist))
    assert f["geo_speed_kmh"] > 900
