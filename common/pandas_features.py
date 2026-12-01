"""Calcul des features et des regles en pandas (API de scoring, tests, notebooks)."""
from __future__ import annotations

import math

import pandas as pd

from common.feature_spec import (
    ALERT_THRESHOLD,
    AMOUNT_MIN_FOR_RULE,
    AMOUNT_RATIO_THRESHOLD,
    GEO_MAX_SPEED_KMH,
    GEO_MIN_DISTANCE_KM,
    GLOBAL_AVG_AMOUNT,
    VELOCITY_MAX_TX,
    VELOCITY_WINDOW_SEC,
    category_index,
    channel_index,
    haversine_km,
)


def build_features(history: pd.DataFrame, avg_amount: float | None = None) -> dict:
    """Features de la DERNIERE transaction de `history` (un seul client).

    history : transactions du client (colonnes du schema), ordre quelconque,
              la derniere par `event_time` est la transaction a scorer.
    avg_amount : moyenne du client (profil), sinon moyenne globale.
    """
    h = history.copy()
    h["event_time"] = pd.to_datetime(h["event_time"], utc=True, format="ISO8601")
    h = h.sort_values("event_time").reset_index(drop=True)
    cur = h.iloc[-1]
    t_cur = pd.Timestamp(cur["event_time"])

    window_start = t_cur - pd.Timedelta(seconds=VELOCITY_WINDOW_SEC)
    times = pd.to_datetime(h["event_time"])
    tx_count_5m = int(((times >= window_start) & (times <= t_cur)).sum())

    geo_speed = 0.0
    distance = 0.0
    if len(h) > 1:
        prev = h.iloc[-2]
        distance = haversine_km(prev["lat"], prev["lon"], cur["lat"], cur["lon"])
        dt_h = max((t_cur - pd.Timestamp(prev["event_time"])).total_seconds() / 3600.0, 1 / 3600.0)
        geo_speed = distance / dt_h

    base = avg_amount if avg_amount and avg_amount > 0 else GLOBAL_AVG_AMOUNT
    amount = float(cur["amount"])
    hour = t_cur.hour
    return {
        "amount": amount,
        "log_amount": math.log1p(amount),
        "hour": hour,
        "is_night": int(hour < 6),
        "channel_idx": channel_index(cur["channel"]),
        "category_idx": category_index(cur["merchant_category"]),
        "tx_count_5m": tx_count_5m,
        "amount_ratio": amount / base,
        "geo_speed_kmh": geo_speed,
        "_distance_km": distance,
    }


def apply_rules(features: dict) -> dict:
    """Applique les regles metier ; retourne rule_score (0-1) et raisons."""
    reasons = []
    score = 0.0
    if features["amount_ratio"] >= AMOUNT_RATIO_THRESHOLD and features["amount"] >= AMOUNT_MIN_FOR_RULE:
        reasons.append("HIGH_AMOUNT")
        score += 0.5
    if features["tx_count_5m"] > VELOCITY_MAX_TX:
        reasons.append("HIGH_VELOCITY")
        score += 0.5
    if features["_distance_km"] > GEO_MIN_DISTANCE_KM and features["geo_speed_kmh"] > GEO_MAX_SPEED_KMH:
        reasons.append("IMPOSSIBLE_TRAVEL")
        score += 0.6
    return {"rule_score": min(score, 1.0), "reasons": reasons}


def combine(rule_score: float, ml_score: float | None) -> float:
    """Score final = max(regles, ML) : une regle forte ne doit pas etre diluee."""
    return max(rule_score, ml_score) if ml_score is not None else rule_score


def is_alert(risk_score: float) -> bool:
    return risk_score >= ALERT_THRESHOLD
