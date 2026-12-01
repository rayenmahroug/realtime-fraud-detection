"""Outils de l'agent d'investigation.

Principe de securite : tous les outils sont en LECTURE SEULE sur l'API de scoring.
`recommend_action` ne bloque rien : il produit une recommandation "en attente de
validation humaine" (human-in-the-loop). Les champs de transaction sont des donnees
non fiables : le prompt systeme interdit d'y obeir comme a des instructions.
"""
from __future__ import annotations

import os
import uuid

import httpx

ALLOWED_ACTIONS = {"monitor", "contact_customer", "temporary_card_block", "escalate_to_analyst", "dismiss_false_positive"}

TOOL_SPECS = [
    {
        "name": "get_stats",
        "description": "Statistiques globales de la plateforme : transactions scorees, nombre d'alertes, taux d'alerte.",
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_recent_alerts",
        "description": "Liste les alertes de fraude les plus recentes, de la plus recente a la plus ancienne.",
        "input_schema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "description": "Nombre d'alertes (defaut 10)"},
                "min_score": {"type": "number", "minimum": 0, "maximum": 1, "description": "Score de risque minimum"},
            },
        },
    },
    {
        "name": "get_alert",
        "description": "Detail d'une alerte a partir de transaction_id : montant, pays, canal, score, raisons de detection.",
        "input_schema": {
            "type": "object",
            "properties": {"transaction_id": {"type": "string"}},
            "required": ["transaction_id"],
        },
    },
    {
        "name": "get_customer",
        "description": "Profil d'un client (montant moyen) et ses scores recents, pour juger si une transaction est inhabituelle.",
        "input_schema": {
            "type": "object",
            "properties": {"customer_id": {"type": "string"}},
            "required": ["customer_id"],
        },
    },
    {
        "name": "recommend_action",
        "description": (
            "Enregistre une RECOMMANDATION d'action sur une transaction. N'execute rien : "
            "un analyste humain doit valider. Actions : " + ", ".join(sorted(ALLOWED_ACTIONS))
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "transaction_id": {"type": "string"},
                "action": {"type": "string", "enum": sorted(ALLOWED_ACTIONS)},
                "justification": {"type": "string"},
            },
            "required": ["transaction_id", "action", "justification"],
        },
    },
]


class Tools:
    def __init__(self, api_url: str | None = None, client: httpx.Client | None = None):
        self.api_url = (api_url or os.getenv("API_URL", "http://api:8000")).rstrip("/")
        self.client = client or httpx.Client(timeout=10)

    def _get(self, path: str, **params):
        try:
            r = self.client.get(f"{self.api_url}{path}", params=params or None)
            if r.status_code == 404:
                return {"error": "introuvable"}
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as exc:
            return {"error": f"API indisponible : {exc.__class__.__name__}"}

    def get_stats(self):
        return self._get("/stats")

    def list_recent_alerts(self, limit: int = 10, min_score: float = 0.0):
        limit = max(1, min(int(limit), 50))
        return self._get("/alerts", limit=limit, min_score=min_score)

    def get_alert(self, transaction_id: str):
        return self._get(f"/alerts/{transaction_id}")

    def get_customer(self, customer_id: str):
        return self._get(f"/customers/{customer_id}")

    def recommend_action(self, transaction_id: str, action: str, justification: str):
        if action not in ALLOWED_ACTIONS:
            return {"error": f"action non autorisee : {action}"}
        return {
            "recommendation_id": str(uuid.uuid4()),
            "transaction_id": transaction_id,
            "action": action,
            "justification": justification[:500],
            "status": "pending_human_approval",
            "executed": False,
        }

    def dispatch(self, name: str, args: dict):
        fn = {
            "get_stats": self.get_stats,
            "list_recent_alerts": self.list_recent_alerts,
            "get_alert": self.get_alert,
            "get_customer": self.get_customer,
            "recommend_action": self.recommend_action,
        }.get(name)
        if fn is None:
            return {"error": f"outil inconnu : {name}"}
        try:
            return fn(**args)
        except TypeError as exc:
            return {"error": f"arguments invalides : {exc}"}
