"""Service Agent : POST /chat -> reponse + trace des outils utilises."""
from __future__ import annotations

import os

from fastapi import FastAPI
from pydantic import BaseModel, Field

from agent import offline_agent
from agent.tools import Tools

app = FastAPI(title="Fraud Investigation Agent", version="1.0.0")
tools = Tools()


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=2000)
    history: list[dict] = []


class ChatResponse(BaseModel):
    answer: str
    tool_calls: list[dict]
    mode: str


def _mode() -> str:
    if os.getenv("LLM_PROVIDER", "none") == "anthropic" and os.getenv("ANTHROPIC_API_KEY"):
        return "llm"
    return "rules"


@app.get("/health")
def health():
    return {"status": "ok", "mode": _mode()}


@app.post("/chat", response_model=ChatResponse)
def chat(req: ChatRequest):
    mode = _mode()
    if mode == "llm":
        try:
            from agent import llm_agent

            text, trace = llm_agent.answer(req.message, req.history, tools)
            return ChatResponse(answer=text, tool_calls=trace, mode="llm")
        except Exception as exc:  # LLM indisponible -> degradation propre vers le mode regles
            print(f"[agent] LLM en erreur ({exc.__class__.__name__}), repli sur les regles", flush=True)
    text, trace = offline_agent.answer(req.message, tools)
    return ChatResponse(answer=text, tool_calls=trace, mode="rules")
