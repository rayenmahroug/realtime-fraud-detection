import pandas as pd
import pytest

pytest.importorskip("great_expectations")

from batch.quality_checks import validate  # noqa: E402

GOOD = pd.DataFrame({
    "transaction_id": ["a", "b"], "customer_id": ["c1", "c2"], "amount": [10.0, 20.0],
    "risk_score": [0.1, 0.9], "channel": ["pos", "online"], "lat": [36.8, 48.8], "lon": [10.1, 2.3],
})


def test_valid_data_passes_all_expectations():
    assert all(ok for _, ok in validate(GOOD))


def test_corrupted_data_is_caught():
    bad = GOOD.copy()
    bad.loc[1, "transaction_id"] = "a"   # doublon
    bad.loc[0, "amount"] = -5            # montant negatif
    bad.loc[1, "channel"] = "fax"        # canal inconnu
    failed = {name for name, ok in validate(bad) if not ok}
    assert any("Unique" in n for n in failed)
    assert any("(amount)" in n for n in failed)
    assert any("InSet" in n for n in failed)
