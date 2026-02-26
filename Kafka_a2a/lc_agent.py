from __future__ import annotations
import json

from langchain.agents import create_agent
from langchain_core.tools import tool
from formation_tools import compute_formation

@tool
def formation_tool(formation: str) -> dict:
    """Return formation JSON with exactly 15 points for CIRCLE/STAR/LINE."""
    return compute_formation(formation)

SYSTEM = """
You are the Formation Controller.
You MUST call the tool `formation_tool`.
Return ONLY the tool result as JSON (no extra text).
"""

def build_agent():
    return create_agent(
        model="openai:gpt-4o-mini",
        tools=[formation_tool],
        system_prompt=SYSTEM,
    )

def _to_text(x) -> str:
    # LangChain puede devolver AIMessage, dict con messages, etc.
    if x is None:
        return ""
    if isinstance(x, str):
        return x
    if isinstance(x, dict):
        # forma típica: {"output": "..."} o {"messages":[...]}
        if "output" in x:
            return _to_text(x["output"])
        if "content" in x and isinstance(x["content"], str):
            return x["content"]
        if "messages" in x and x["messages"]:
            last = x["messages"][-1]
            return _to_text(last)
        return json.dumps(x, ensure_ascii=False, default=str)

    # AIMessage / BaseMessage suelen tener .content
    content = getattr(x, "content", None)
    if isinstance(content, str):
        return content

    return str(x)

async def run_agent(user_text: str) -> dict:
    agent = build_agent()
    out = await agent.ainvoke({"input": user_text})

    text = _to_text(out).strip()
    # Si el agente devuelve JSON como texto, parseamos
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
        return {"result": parsed}
    except Exception:
        # Si por alguna razón no fue JSON, igual devolvemos dict JSON-safe
        return {"text": text}