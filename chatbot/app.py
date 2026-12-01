"""Interface chatbot (Streamlit) pour les analystes fraude."""
import os

import httpx
import streamlit as st

AGENT_URL = os.getenv("AGENT_URL", "http://agent:8001")

st.set_page_config(page_title="Assistant Fraude", page_icon="🛡️", layout="wide")
st.title("🛡️ Assistant d'investigation fraude")

if "messages" not in st.session_state:
    st.session_state.messages = []


def ask(text: str):
    history = [{"role": m["role"], "content": m["content"]} for m in st.session_state.messages]
    st.session_state.messages.append({"role": "user", "content": text})
    try:
        r = httpx.post(f"{AGENT_URL}/chat", json={"message": text, "history": history}, timeout=60)
        r.raise_for_status()
        data = r.json()
        st.session_state.messages.append({
            "role": "assistant", "content": data["answer"],
            "tools": data["tool_calls"], "mode": data["mode"],
        })
    except httpx.HTTPError as exc:
        st.session_state.messages.append({
            "role": "assistant", "content": f"Agent indisponible ({exc.__class__.__name__}).",
            "tools": [], "mode": "error",
        })


with st.sidebar:
    st.header("Raccourcis")
    for label, q in [
        ("📊 Statistiques", "statistiques"),
        ("🚨 Dernieres alertes", "dernieres alertes"),
        ("🔥 Alertes score > 0.8", "alertes avec score > 0.8"),
    ]:
        if st.button(label, use_container_width=True):
            ask(q)
    if st.button("🗑️ Effacer la conversation", use_container_width=True):
        st.session_state.messages = []
        st.rerun()
    try:
        mode = httpx.get(f"{AGENT_URL}/health", timeout=3).json().get("mode", "?")
        st.caption(f"Mode agent : **{mode}** ({'LLM' if mode == 'llm' else 'regles, sans LLM'})")
    except httpx.HTTPError:
        st.caption("Agent injoignable")
    st.caption("L'agent est en lecture seule : ses recommandations d'action doivent etre validees par un humain.")

for m in st.session_state.messages:
    with st.chat_message(m["role"]):
        st.markdown(m["content"])
        if m.get("tools"):
            with st.expander(f"🔧 {len(m['tools'])} appel(s) d'outil"):
                st.json(m["tools"])

if prompt := st.chat_input("Ex : detail de la transaction <id>, profil du client C000123…"):
    ask(prompt)
    st.rerun()
