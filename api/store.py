"""Couche d'acces Redis (serving a faible latence) : historiques, profils, scores, alertes."""
from __future__ import annotations

import json
from datetime import datetime, timezone

TTL_SEC = 24 * 3600
HISTORY_MAX = 50
ALERT_INDEX_MAX = 5000


def _epoch(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()


class Store:
    def __init__(self, redis_client):
        self.r = redis_client

    # --- historique client (pour les regles temporelles de /score) ---
    def add_history(self, tx: dict) -> None:
        key = f"hist:{tx['customer_id']}"
        self.r.lpush(key, json.dumps(tx))
        self.r.ltrim(key, 0, HISTORY_MAX - 1)
        self.r.expire(key, TTL_SEC)

    def get_history(self, customer_id: str) -> list[dict]:
        return [json.loads(x) for x in self.r.lrange(f"hist:{customer_id}", 0, -1)]

    # --- profil client (alimente par le batch Gold) ---
    def set_profile(self, customer_id: str, avg_amount: float, n_tx: int = 0) -> None:
        self.r.hset(f"profile:{customer_id}", mapping={"avg_amount": avg_amount, "n_tx": n_tx})

    def get_profile(self, customer_id: str) -> dict | None:
        h = self.r.hgetall(f"profile:{customer_id}")
        if not h:
            return None
        dec = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
               for k, v in h.items()}
        return {"avg_amount": float(dec["avg_amount"]), "n_tx": int(float(dec.get("n_tx", 0)))}

    # --- scores recents par client (alimente par alert_sink depuis le topic `scores`) ---
    def add_customer_score(self, rec: dict) -> None:
        key = f"cust_scores:{rec['customer_id']}"
        self.r.lpush(key, json.dumps(rec))
        self.r.ltrim(key, 0, 99)
        self.r.expire(key, TTL_SEC)

    def customer_scores(self, customer_id: str, limit: int = 20) -> list[dict]:
        return [json.loads(x) for x in self.r.lrange(f"cust_scores:{customer_id}", 0, limit - 1)]

    # --- alertes ---
    def save_alert(self, rec: dict) -> bool:
        """Idempotent : retourne False si l'alerte existait deja (at-least-once Kafka)."""
        tid = rec["transaction_id"]
        if not self.r.set(f"alert:{tid}", json.dumps(rec), nx=True, ex=TTL_SEC):
            return False
        ts = _epoch(rec["event_time"]) if rec.get("event_time") else datetime.now(timezone.utc).timestamp()
        self.r.zadd("alerts:idx", {tid: ts})
        self.r.zremrangebyrank("alerts:idx", 0, -ALERT_INDEX_MAX - 1)
        return True

    def get_alert(self, tid: str) -> dict | None:
        raw = self.r.get(f"alert:{tid}")
        return json.loads(raw) if raw else None

    def recent_alerts(self, limit: int = 20, min_score: float = 0.0) -> list[dict]:
        out: list[dict] = []
        for tid in self.r.zrevrange("alerts:idx", 0, 499):
            tid = tid.decode() if isinstance(tid, bytes) else tid
            rec = self.get_alert(tid)
            if rec and float(rec.get("risk_score", 0)) >= min_score:
                out.append(rec)
                if len(out) >= limit:
                    break
        return out

    # --- compteurs ---
    def incr(self, name: str, n: int = 1) -> None:
        self.r.incrby(f"stat:{name}", n)

    def stats(self) -> dict:
        def g(name):
            v = self.r.get(f"stat:{name}")
            return int(v) if v else 0

        scored, alerts = g("scored"), g("alerts")
        return {
            "transactions_scored": scored,
            "alerts": alerts,
            "alert_rate_pct": round(100.0 * alerts / scored, 3) if scored else 0.0,
            "alerts_in_index": int(self.r.zcard("alerts:idx")),
        }
