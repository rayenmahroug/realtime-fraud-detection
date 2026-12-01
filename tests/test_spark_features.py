"""Verifie que la logique Spark (streaming/Gold) == logique pandas (API), sur les memes donnees.

Necessite pyspark + Java ; ignore sinon (installe en CI).
"""
from datetime import timedelta

import pandas as pd
import pytest

pyspark = pytest.importorskip("pyspark")

from common.feature_spec import FEATURE_COLUMNS  # noqa: E402
from common.pandas_features import apply_rules, build_features  # noqa: E402
from tests.conftest import T0, tx  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("t")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def _scenario():
    rows = []
    # client A : velocite (7 tx en 30 s)
    rows += [tx("A", 30, t=T0 + timedelta(seconds=5 * i), tid=f"a{i}") for i in range(7)]
    # client B : voyage impossible TN -> US en 8 min
    rows += [tx("B", 40, "TN", T0, tid="b0"), tx("B", 45, "US", T0 + timedelta(minutes=8), tid="b1")]
    # client C : gros montant
    rows += [tx("C", 40, t=T0, tid="c0"), tx("C", 1200, t=T0 + timedelta(hours=1), category="luxury", tid="c1")]
    return rows


def test_spark_matches_pandas(spark):
    from pyspark.sql import functions as F

    from common.spark_features import BASE_COLS, add_features, add_rules

    rows = _scenario()
    pdf = pd.DataFrame(rows)
    sdf = spark.createDataFrame(pdf[BASE_COLS]).withColumn("event_time", F.to_timestamp("event_time"))
    profiles = spark.createDataFrame(pd.DataFrame(
        {"customer_id": ["A", "B", "C"], "avg_amount_30d": [30.0, 40.0, 40.0]}))
    out = add_rules(add_features(sdf, profiles)).toPandas().set_index("transaction_id")

    for cid in "ABC":
        hist = pdf[pdf.customer_id == cid].sort_values("event_time")
        for k in range(len(hist)):
            sub = hist.iloc[: k + 1]
            tid = sub.iloc[-1]["transaction_id"]
            avg = {"A": 30.0, "B": 40.0, "C": 40.0}[cid]
            f = build_features(sub, avg_amount=avg)
            r = apply_rules(f)
            for col in FEATURE_COLUMNS:
                assert out.loc[tid, col] == pytest.approx(f[col], rel=1e-3, abs=1e-3), (tid, col)
            assert out.loc[tid, "rule_score"] == pytest.approx(r["rule_score"]), tid
            assert set(filter(None, out.loc[tid, "reasons"].split(","))) == set(r["reasons"]), tid
