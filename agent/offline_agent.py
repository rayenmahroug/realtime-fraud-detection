"""Mode hors-LLM : routeur d'intentions par regles (aucune cle API requise).

Permet de faire la demo et les tests sans LLM ; le mode LLM (agent/llm_agent.py)
reprend les memes outils avec un raisonnement multi-etapes.
"""
from __future__ import annotations

import re

from agent.tools import Tools

UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
CUSTOMER_RE = re.compile(r"\bC\d{6}\b", re.IGNORECASE)

HELP = (
    "Je peux vous aider a investiguer les fraudes. Essayez :\n"
    "- « statistiques » ou « taux d'alerte »\n"
    "- « dernieres alertes » (ou « alertes avec score > 0.8 »)\n"
    "- « detail de la transaction <id> »\n"
    "- « profil du client C000123 »"
)


def _fmt_alert(a: dict) -> str:
    return (f"- {a.get('transaction_id', '?')[:8]}… | client {a.get('customer_id')} | "
            f"{a.get('amount')} {a.get('currency', 'EUR')} | {a.get('country')} | "
            f"score {a.get('risk_score')} | raisons : {a.get('reasons') or 'score ML'}")


def answer(message: str, tools: Tools) -> tuple[str, list[dict]]:
    """Retourne (reponse, trace_des_appels_outils)."""
    trace: list[dict] = []
    text = message.lower()

    def call(name, **args):
        trace.append({"tool": name, "input": args})
        return tools.dispatch(name, args)

    m = UUID_RE.search(message)
    if m:
        a = call("get_alert", transaction_id=m.group(0))
        if "error" in a:
            return f"Aucune alerte trouvee pour {m.group(0)} (ce n'est peut-etre pas une alerte).", trace
        reply = "Detail de l'alerte :\n" + _fmt_alert(a)
        cust = call("get_customer", customer_id=a["customer_id"])
        prof = (cust or {}).get("profile")
        if prof:
            ratio = a["amount"] / prof["avg_amount"] if prof["avg_amount"] else None
            if ratio:
                reply += f"\nMontant moyen du client : {prof['avg_amount']:.2f} (cette transaction = x{ratio:.1f})."
        return reply, trace

    c = CUSTOMER_RE.search(message)
    if c:
        cid = c.group(0).upper()
        cust = call("get_customer", customer_id=cid)
        if "error" in cust:
            return f"Impossible de recuperer le client {cid} : {cust['error']}", trace
        prof = cust.get("profile")
        lines = [f"Client {cid}"]
        lines.append(f"Montant moyen : {prof['avg_amount']:.2f}" if prof else "Pas encore de profil batch.")
        scores = cust.get("recent_scores", [])
        n_alert = sum(1 for s in scores if s.get("is_alert"))
        lines.append(f"{len(scores)} transactions recentes, dont {n_alert} alertes.")
        return "\n".join(lines), trace

    if any(k in text for k in ("stat", "taux", "kpi", "combien")):
        s = call("get_stats")
        if "error" in s:
            return f"Statistiques indisponibles : {s['error']}", trace
        return (f"{s['transactions_scored']} transactions scorees, {s['alerts']} alertes "
                f"({s['alert_rate_pct']} %)."), trace

    if any(k in text for k in ("alerte", "fraude", "suspect", "dernier", "recent")):
        score = re.search(r"(?:score|>)\s*[>=]*\s*(0?\.\d+)", text)
        res = call("list_recent_alerts", limit=10, min_score=float(score.group(1)) if score else 0.0)
        if "error" in res:
            return f"Alertes indisponibles : {res['error']}", trace
        alerts = res.get("alerts", [])
        if not alerts:
            return "Aucune alerte pour le moment.", trace
        return f"{len(alerts)} alertes recentes :\n" + "\n".join(_fmt_alert(a) for a in alerts), trace

    return HELP, trace
