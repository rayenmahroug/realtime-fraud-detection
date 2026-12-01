"""API de scoring (FastAPI) : /score, /alerts, /customers, /stats."""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

import pandas as pd
import redis
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from api.store import Store
from common.feature_spec import FEATURE_COLUMNS
from common.pandas_features import apply_rules, build_features, combine, is_alert

_model = None


def load_model():
    uri = os.getenv("MODEL_URI", "")
    if not uri:
        return None
    try:
        import mlflow.sklearn

        return mlflow.sklearn.load_model(uri)
    except Exception as exc:  # modele pas encore entraine : on reste en mode regles
        print(f"[api] modele {uri} indisponible ({exc}); mode regles seules", flush=True)
        return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _model
    _model = load_model()
    yield


app = FastAPI(title="Fraud Scoring API", version="1.0.0", lifespan=lifespan)


def get_store() -> Store:
    return Store(redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0")))


class Transaction(BaseModel):
    transaction_id: str
    customer_id: str
    merchant_id: str = "M00000"
    merchant_category: str
    amount: float = Field(gt=0)
    currency: str = "EUR"
    country: str
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    channel: str
    event_time: str


class ScoreResponse(BaseModel):
    transaction_id: str
    risk_score: float
    rule_score: float
    ml_score: float | None
    is_alert: bool
    reasons: list[str]
    explanation: list[dict] | None = None


@app.get("/health")
def health():
    return {"status": "ok", "model_loaded": _model is not None}


@app.post("/score", response_model=ScoreResponse)
def score(tx: Transaction, explain: bool = False, store: Store = Depends(get_store)):
    d = tx.model_dump()
    history = store.get_history(tx.customer_id) + [d]
    profile = store.get_profile(tx.customer_id)
    feats = build_features(pd.DataFrame(history), profile["avg_amount"] if profile else None)
    rules = apply_rules(feats)

    ml_score = None
    explanation = None
    if _model is not None:
        X = pd.DataFrame([{c: feats[c] for c in FEATURE_COLUMNS}])
        ml_score = float(_model.predict_proba(X)[:, 1][0])
        if explain:
            from ml.explain import explain as explain_fn

            explanation = explain_fn(_model, feats)

    risk = combine(rules["rule_score"], ml_score)
    alert = is_alert(risk)
    store.add_history(d)
    store.incr("scored")
    resp = ScoreResponse(
        transaction_id=tx.transaction_id, risk_score=round(risk, 4),
        rule_score=rules["rule_score"], ml_score=None if ml_score is None else round(ml_score, 4),
        is_alert=alert, reasons=rules["reasons"], explanation=explanation,
    )
    if alert:
        rec = {**d, **resp.model_dump(exclude={"explanation"}), "reasons": ",".join(rules["reasons"]),
               "source": "api"}
        if store.save_alert(rec):
            store.incr("alerts")
    return resp


@app.get("/alerts")
def alerts(limit: int = Query(20, ge=1, le=200), min_score: float = Query(0.0, ge=0, le=1),
           store: Store = Depends(get_store)):
    return {"alerts": store.recent_alerts(limit, min_score)}


@app.get("/alerts/{transaction_id}")
def alert_detail(transaction_id: str, store: Store = Depends(get_store)):
    rec = store.get_alert(transaction_id)
    if not rec:
        raise HTTPException(404, "alerte introuvable")
    return rec


@app.get("/customers/{customer_id}")
def customer(customer_id: str, store: Store = Depends(get_store)):
    return {
        "customer_id": customer_id,
        "profile": store.get_profile(customer_id),
        "recent_scores": store.customer_scores(customer_id, 20),
    }


@app.get("/stats")
def stats(store: Store = Depends(get_store)):
    return store.stats()
