from __future__ import annotations

import json
from langchain.agents import create_agent


SYSTEM = """
You are an orchestrator router.

Given:
- a user request
- a list of available skills

Choose the single best skill.

Output ONLY valid JSON:
{"skill": "<skill_name>"}

Rules:
- skill MUST be exactly one of the provided skills (case-insensitive).
- No extra keys, no explanations, no markdown.
"""


def build_router_agent():
    return create_agent(
        model="openai:gpt-4o-mini",
        tools=[],
        system_prompt=SYSTEM,
    )


async def choose_skill_llm(user_text: str, available_skills: list[str]) -> str:
    agent = build_router_agent()

    prompt = (
        "User request:\n"
        f"{user_text}\n\n"
        "Available skills:\n"
        f"{available_skills}\n"
    )

    out = await agent.ainvoke({"input": prompt})

    # create_agent usual: {"output": "..."}
    raw = None
    if isinstance(out, dict) and isinstance(out.get("output"), str):
        raw = out["output"]
    else:
        raw = getattr(out, "content", None) or str(out)

    data = json.loads(raw)
    skill = str(data["skill"]).strip().lower()

    allowed = {s.lower() for s in available_skills}
    if skill not in allowed:
        raise ValueError(f"LLM returned invalid skill '{skill}'. Allowed={sorted(allowed)}")

    return skill