"""Contrat de features partage entre streaming (Spark), batch/entrainement et API.

Toute modification ici doit etre repercutee dans :
  - common/spark_features.py  (streaming + couche Gold)
  - common/pandas_features.py (API de scoring + tests)
"""
import math

CHANNELS = ["pos", "online", "atm", "mobile"]
CATEGORIES = [
    "grocery", "fuel", "restaurant", "utilities", "electronics",
    "travel", "luxury", "gambling", "crypto",
]

# Pays simules : code -> (latitude, longitude)
COUNTRIES = {
    "TN": (36.80, 10.18),
    "FR": (48.85, 2.35),
    "DE": (52.52, 13.40),
    "IT": (41.90, 12.50),
    "US": (38.90, -77.04),
    "CN": (39.90, 116.40),
    "AE": (25.20, 55.27),
    "BR": (-15.78, -47.93),
}

FEATURE_COLUMNS = [
    "amount",
    "log_amount",
    "hour",
    "is_night",
    "channel_idx",
    "category_idx",
    "tx_count_5m",
    "amount_ratio",
    "geo_speed_kmh",
]

# Seuils des regles (partages streaming / API)
VELOCITY_WINDOW_SEC = 300
VELOCITY_MAX_TX = 5
AMOUNT_RATIO_THRESHOLD = 8.0
AMOUNT_MIN_FOR_RULE = 300.0
GEO_MIN_DISTANCE_KM = 1000.0
GEO_MAX_SPEED_KMH = 900.0
GLOBAL_AVG_AMOUNT = 60.0
ALERT_THRESHOLD = 0.5


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance grand-cercle en km (version Python pure)."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def channel_index(channel: str) -> int:
    return CHANNELS.index(channel) if channel in CHANNELS else -1


def category_index(category: str) -> int:
    return CATEGORIES.index(category) if category in CATEGORIES else -1
