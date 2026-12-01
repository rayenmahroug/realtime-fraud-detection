from datetime import timedelta

import fakeredis
import pytest
from fastapi.testclient import TestClient

from api.main import app, get_store
from api.store import Store
from tests.conftest import T0, tx


@pytest.fixture
def client():
    store = Store(fakeredis.FakeRedis())
    app.dependency_overrides[get_store] = lambda: store
    yield TestClient(app), store
    app.dependency_overrides.clear()


def test_health(client):
    c, _ = client
    assert c.get("/health").json()["status"] == "ok"


def test_normal_transaction_not_alert(client):
    c, _ = client
    r = c.post("/score", json=tx(tid="ok-1"))
    assert r.status_code == 200
    assert r.json()["is_alert"] is False


def test_big_amount_creates_alert_and_is_queryable(client):
    c, store = client
    store.set_profile("C000001", 50.0, 100)
    r = c.post("/score", json=tx(tid="big-1", amount=1500, category="luxury", channel="online"))
    body = r.json()
    assert body["is_alert"] and "HIGH_AMOUNT" in body["reasons"]
    detail = c.get("/alerts/big-1")
    assert detail.status_code == 200 and detail.json()["amount"] == 1500
    assert any(a["transaction_id"] == "big-1" for a in c.get("/alerts").json()["alerts"])


def test_velocity_across_calls_uses_redis_history(client):
    c, _ = client
    last = None
    for i in range(7):
        last = c.post("/score", json=tx(tid=f"v-{i}", t=T0 + timedelta(seconds=5 * i))).json()
    assert "HIGH_VELOCITY" in last["reasons"]


def test_impossible_travel_across_calls(client):
    c, _ = client
    c.post("/score", json=tx(tid="g-1", country="TN", t=T0))
    r = c.post("/score", json=tx(tid="g-2", country="US", t=T0 + timedelta(minutes=8))).json()
    assert "IMPOSSIBLE_TRAVEL" in r["reasons"]


def test_alert_is_idempotent_and_counted_once(client):
    _, store = client
    rec = {"transaction_id": "dup", "customer_id": "C1", "event_time": T0.isoformat(), "risk_score": 0.9}
    assert store.save_alert(rec) is True
    assert store.save_alert(rec) is False


def test_validation_rejects_bad_payload(client):
    c, _ = client
    assert c.post("/score", json={**tx(), "amount": -5}).status_code == 422
    assert c.post("/score", json={**tx(), "lat": 120}).status_code == 422


def test_unknown_alert_404(client):
    c, _ = client
    assert c.get("/alerts/nope").status_code == 404


def test_stats(client):
    c, _ = client
    c.post("/score", json=tx(tid="s-1"))
    assert c.get("/stats").json()["transactions_scored"] == 1
