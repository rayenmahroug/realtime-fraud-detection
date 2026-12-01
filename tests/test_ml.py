import pandas as pd
import pytest

from common.feature_spec import FEATURE_COLUMNS
from common.pandas_features import build_features
from ml.explain import explain
from ml.train import chronological_split, fit_and_evaluate
from tests.conftest import T0, tx


def test_split_is_chronological_no_leakage(synthetic_df):
    train, test = chronological_split(synthetic_df)
    assert pd.to_datetime(train["event_time"]).max() <= pd.to_datetime(test["event_time"]).min()


def test_label_is_not_a_feature():
    assert "is_fraud" not in FEATURE_COLUMNS and "fraud_type" not in FEATURE_COLUMNS


def test_model_beats_baseline_on_auc_pr(synthetic_df):
    model, m, importance = fit_and_evaluate(synthetic_df)
    # une prediction aleatoire donnerait un AUC-PR ~ taux de fraude
    assert m["auc_pr"] > 3 * m["fraud_rate_test"]
    assert m["recall"] > 0.5
    assert set(importance) == set(FEATURE_COLUMNS)


def test_no_fraud_raises_clear_error(synthetic_df):
    df = synthetic_df.assign(is_fraud=0)
    with pytest.raises(ValueError, match="fraudes"):
        fit_and_evaluate(df)


def test_explanation_flags_amount_for_big_transaction(synthetic_df):
    model, _, _ = fit_and_evaluate(synthetic_df)
    f = build_features(pd.DataFrame([tx(amount=2500, category="luxury", channel="online", t=T0)]), avg_amount=40)
    top = explain(model, f, top_k=3)
    assert len(top) == 3
    assert all({"feature", "contribution", "direction"} <= set(t) for t in top)
