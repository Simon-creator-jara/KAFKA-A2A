from __future__ import annotations

import json
import re
from langchain.agents import create_agent
from langchain_core.tools import tool


def normalize_expr(expr: str) -> str:
    s = (expr or "").strip()
    # 'x' como multiplicación
    s = re.sub(r"(?i)\bx\b", "*", s)
    s = s.replace("×", "*")
    return s


def eval_math_impl(expression: str) -> dict:
    """Lógica REAL (callable normal)."""
    expr = normalize_expr(expression)

    # allow only digits, operators, parentheses, spaces, decimals
    if not re.fullmatch(r"[0-9\.\s\+\-\*\/\(\)]+", expr):
        return {"ok": False, "error": "Unsupported expression", "expression": expression, "normalized": expr}

    try:
        val = eval(expr, {"__builtins__": {}}, {})
        return {"ok": True, "expression": expression, "normalized": expr, "result": val}
    except Exception as e:
        return {"ok": False, "expression": expression, "normalized": expr, "error": str(e)}


@tool
def eval_math(expression: str) -> dict:
    """Tool wrapper (LangChain)."""
    return eval_math_impl(expression)


SYSTEM = """
You are a calculator.
You MUST call the tool `eval_math` exactly once with the user's expression.
Return ONLY the tool result as JSON. Do not add examples. Do not add extra keys.
"""


def build_agent():
    return create_agent(
        model="openai:gpt-4o-mini",
        tools=[eval_math],
        system_prompt=SYSTEM,
    )


async def run_math_agent(user_text: str) -> dict:
    agent = build_agent()

    # Intentamos via agente (LLM)
    try:
        out = await agent.ainvoke({"input": user_text})

        # create_agent suele devolver {"output": "<json>"}
        if isinstance(out, dict) and isinstance(out.get("output"), str):
            return json.loads(out["output"])

        # o puede devolver message-like con .content
        content = getattr(out, "content", None)
        if isinstance(content, str):
            return json.loads(content)

    except Exception:
        # si el LLM/toolchain falla, caemos al cálculo determinístico
        pass

    return eval_math_impl(user_text)