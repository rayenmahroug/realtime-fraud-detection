"""Features + regles en Spark (streaming et couche Gold).

Meme logique que common/pandas_features.py ; les deux suivent common/feature_spec.py.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.feature_spec import (
    AMOUNT_MIN_FOR_RULE,
    AMOUNT_RATIO_THRESHOLD,
    CATEGORIES,
    CHANNELS,
    GEO_MAX_SPEED_KMH,
    GEO_MIN_DISTANCE_KM,
    GLOBAL_AVG_AMOUNT,
    VELOCITY_MAX_TX,
    VELOCITY_WINDOW_SEC,
)

BASE_COLS = [
    "transaction_id", "customer_id", "merchant_id", "merchant_category",
    "amount", "currency", "country", "lat", "lon", "channel", "event_time",
]


def _haversine(lat1, lon1, lat2, lon2):
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi = p2 - p1
    dl = F.radians(lon2 - lon1)
    a = F.pow(F.sin(dphi / 2), 2) + F.cos(p1) * F.cos(p2) * F.pow(F.sin(dl / 2), 2)
    return F.lit(2 * 6371.0) * F.asin(F.sqrt(a))


def _index_expr(col, values):
    expr = F.lit(-1)
    for i, v in reversed(list(enumerate(values))):
        expr = F.when(F.col(col) == v, F.lit(i)).otherwise(expr)
    return expr


def add_features(df: DataFrame, profiles: DataFrame | None) -> DataFrame:
    """Ajoute les features sur `df` (qui doit contenir assez d'historique par client).

    profiles : table (customer_id, avg_amount_30d) ou None.
    """
    w_order = Window.partitionBy("customer_id").orderBy("ts")
    w_range = (
        Window.partitionBy("customer_id").orderBy("ts").rangeBetween(-VELOCITY_WINDOW_SEC, 0)
    )
    out = (
        df.withColumn("ts", F.col("event_time").cast("double"))
        .withColumn("tx_count_5m", F.count(F.lit(1)).over(w_range))
        .withColumn("prev_lat", F.lag("lat").over(w_order))
        .withColumn("prev_lon", F.lag("lon").over(w_order))
        .withColumn("prev_ts", F.lag("ts").over(w_order))
        .withColumn(
            "distance_km",
            F.when(
                F.col("prev_lat").isNotNull(),
                _haversine(F.col("prev_lat"), F.col("prev_lon"), F.col("lat"), F.col("lon")),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "geo_speed_kmh",
            F.when(
                F.col("prev_ts").isNotNull(),
                F.col("distance_km")
                / F.greatest((F.col("ts") - F.col("prev_ts")) / 3600.0, F.lit(1 / 3600.0)),
            ).otherwise(F.lit(0.0)),
        )
    )

    if profiles is not None:
        out = out.join(F.broadcast(profiles.select("customer_id", "avg_amount_30d")), "customer_id", "left")
    else:
        out = out.withColumn("avg_amount_30d", F.lit(None).cast("double"))

    base = F.when(F.col("avg_amount_30d") > 0, F.col("avg_amount_30d")).otherwise(F.lit(GLOBAL_AVG_AMOUNT))
    return (
        out.withColumn("amount_ratio", F.col("amount") / base)
        .withColumn("log_amount", F.log1p(F.col("amount")))
        .withColumn("hour", F.hour("event_time"))
        .withColumn("is_night", (F.col("hour") < 6).cast("int"))
        .withColumn("channel_idx", _index_expr("channel", CHANNELS))
        .withColumn("category_idx", _index_expr("merchant_category", CATEGORIES))
    )


def add_rules(df: DataFrame) -> DataFrame:
    """Ajoute rule_score et reasons (a appeler apres add_features)."""
    r_amount = (F.col("amount_ratio") >= AMOUNT_RATIO_THRESHOLD) & (F.col("amount") >= AMOUNT_MIN_FOR_RULE)
    r_velocity = F.col("tx_count_5m") > VELOCITY_MAX_TX
    r_geo = (F.col("distance_km") > GEO_MIN_DISTANCE_KM) & (F.col("geo_speed_kmh") > GEO_MAX_SPEED_KMH)
    score = (
        F.when(r_amount, 0.5).otherwise(0.0)
        + F.when(r_velocity, 0.5).otherwise(0.0)
        + F.when(r_geo, 0.6).otherwise(0.0)
    )
    reasons = F.concat_ws(
        ",",
        F.when(r_amount, F.lit("HIGH_AMOUNT")),
        F.when(r_velocity, F.lit("HIGH_VELOCITY")),
        F.when(r_geo, F.lit("IMPOSSIBLE_TRAVEL")),
    )
    return df.withColumn("rule_score", F.least(score, F.lit(1.0))).withColumn("reasons", reasons)
