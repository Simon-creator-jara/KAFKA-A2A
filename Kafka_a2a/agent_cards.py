from __future__ import annotations

from a2a.types import AgentCard, AgentCapabilities, AgentSkill


def formation_card(bootstrap: str, request_topic: str) -> AgentCard:
    return AgentCard(
        name="formation-agent",
        description="Generates satellite formations (STAR/CIRCLE/LINE) as JSON points.",
        version="0.1.0",
        url=f"kafka://{bootstrap}/{request_topic}",
        capabilities=AgentCapabilities(streaming=False),
        defaultInputModes=["text/plain"],
        defaultOutputModes=["application/json"],
        skills=[
            AgentSkill(
                id="skill.formation.v1",
                name="formation",
                description="Return formation JSON with 15 points for STAR/CIRCLE/LINE.",
                tags=["formation", "satellite", "geometry"],
                inputModes=["text/plain"],
                outputModes=["application/json"],
            )
        ],
    )


def math_card(bootstrap: str, request_topic: str) -> AgentCard:
    return AgentCard(
        name="math-agent",
        description="Solves simple arithmetic expressions and returns JSON result.",
        version="0.1.0",
        url=f"kafka://{bootstrap}/{request_topic}",
        capabilities=AgentCapabilities(streaming=False),
        defaultInputModes=["text/plain"],
        defaultOutputModes=["application/json"],
        skills=[
            AgentSkill(
                id="skill.math.v1",
                name="math",
                description="Compute arithmetic result for an expression (+-*/ parentheses).",
                tags=["math", "arithmetic", "calculator"],
                inputModes=["text/plain"],
                outputModes=["application/json"],
            )
        ],
    )

def orchestrator_card(bootstrap: str, request_topic: str) -> AgentCard:
    return AgentCard(
        name="orchestrator-agent",
        description="Routes requests to the right agent (formation or math).",
        version="0.1.0",
        url=f"kafka://{bootstrap}/{request_topic}",
        capabilities=AgentCapabilities(streaming=False),
        defaultInputModes=["text/plain"],
        defaultOutputModes=["application/json"],
        skills=[
            AgentSkill(
                id="skill.orchestrate.v1",
                name="orchestrate",
                description="Route user requests to the appropriate agent skill.",
                tags=["router", "orchestrator", "multi-agent"],
                inputModes=["text/plain"],
                outputModes=["application/json"],
            )
        ],
    )