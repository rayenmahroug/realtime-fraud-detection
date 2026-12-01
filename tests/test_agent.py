import httpx
import pytest
from fastapi.testclient import TestClient

from agent import main as agent_main
from agent.offline_agent import answer
from agent.tools import ALLOWED_ACTIONS, TOOL_SPECS, Tools

ALERT = {"transaction_id": "123e4567-e89b-12d3-a456-426614174000", "customer_id": "C000042",
         "amount": 1500.0, "currency": "EUR", "country": "US", "risk_score": 0.9, "reasons": "HIGH_AMOUNT"}


def fake_api(request: httpx.Request) -> httpx.Response:
    p = request.url.path
    if p == "/stats":
        return httpx.Response(200, json={"transactions_scored": 1000, "alerts": 20, "alert_rate_pct": 2.0})
    if p == "/alerts":
        return httpx.Response(200, json={"alerts": [ALERT]})
    if p == f"/alerts/{ALERT['transaction_id']}":
        return httpx.Response(200, json=ALERT)
    if p == "/customers/C000042":
        return httpx.Response(200, json={"customer_id": "C000042", "profile": {"avg_amount": 50.0, "n_tx": 10},
                                         "recent_scores": [{"is_alert": True}, {"is_alert": False}]})
    return httpx.Response(404)


@pytest.fixture
def tools():
    return Tools("http://api", client=httpx.Client(transport=httpx.MockTransport(fake_api)))


def test_stats_intent(tools):
    text, trace = answer("donne-moi les statistiques", tools)
    assert "1000" in text and "2.0" in text
    assert trace[0]["tool"] == "get_stats"


def test_recent_alerts_intent(tools):
    text, trace = answer("quelles sont les dernieres alertes ?", tools)
    assert "C000042" in text and "HIGH_AMOUNT" in text
    assert trace[0]["tool"] == "list_recent_alerts"


def test_alert_detail_includes_customer_ratio(tools):
    text, trace = answer(f"detail de {ALERT['transaction_id']}", tools)
    assert "x30.0" in text
    assert [t["tool"] for t in trace] == ["get_alert", "get_customer"]


def test_customer_intent(tools):
    text, _ = answer("profil du client c000042", tools)
    assert "50.00" in text and "1 alertes" in text


def test_unknown_alert_is_reported_not_invented(tools):
    text, _ = answer("detail de 00000000-0000-0000-0000-000000000000", tools)
    assert "Aucune alerte" in text


def test_unknown_message_returns_help(tools):
    text, trace = answer("raconte-moi une blague", tools)
    assert "Essayez" in text and trace == []


def test_api_down_degrades_gracefully():
    def boom(request):
        raise httpx.ConnectError("down")
    t = Tools("http://api", client=httpx.Client(transport=httpx.MockTransport(boom)))
    text, _ = answer("statistiques", t)
    assert "indisponibles" in text


def test_recommend_action_never_executes(tools):
    r = tools.recommend_action("t1", "temporary_card_block", "montant x30")
    assert r["status"] == "pending_human_approval" and r["executed"] is False


def test_recommend_action_rejects_unlisted_action(tools):
    assert "error" in tools.recommend_action("t1", "wire_money_back", "x")


def test_no_tool_can_mutate_state():
    # garde-fou : aucun outil expose a l'agent n'appelle d'endpoint d'ecriture
    names = {t["name"] for t in TOOL_SPECS}
    assert names == {"get_stats", "list_recent_alerts", "get_alert", "get_customer", "recommend_action"}
    assert "block_card" not in ALLOWED_ACTIONS


def test_dispatch_unknown_tool_and_bad_args(tools):
    assert "error" in tools.dispatch("drop_database", {})
    assert "error" in tools.dispatch("get_alert", {"wrong": 1})


def test_chat_endpoint_rules_mode(monkeypatch, tools):
    monkeypatch.setenv("LLM_PROVIDER", "none")
    monkeypatch.setattr(agent_main, "tools", tools)
    r = TestClient(agent_main.app).post("/chat", json={"message": "statistiques"})
    assert r.status_code == 200
    body = r.json()
    assert body["mode"] == "rules" and "1000" in body["answer"]


def test_chat_rejects_empty_message():
    assert TestClient(agent_main.app).post("/chat", json={"message": ""}).status_code == 422
