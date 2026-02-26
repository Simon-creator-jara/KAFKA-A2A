from __future__ import annotations

import os
from dotenv import load_dotenv
from fastapi import FastAPI

from agent_cards import formation_card, math_card, orchestrator_card

load_dotenv()
app = FastAPI()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

FORMATION_TOPIC = os.getenv("KAFKA_FORMATION_TOPIC", "a2a-formation-request")
MATH_TOPIC = os.getenv("KAFKA_MATH_TOPIC", "a2a-math-request")
ORCHESTRATOR_TOPIC = os.getenv("KAFKA_ORCHESTRATOR_TOPIC", "a2a-orchestrator-request")


@app.get("/.well-known/agent.json")
def list_agents():
    return {
        "agents": [
            orchestrator_card(BOOTSTRAP, ORCHESTRATOR_TOPIC).model_dump(),
            formation_card(BOOTSTRAP, FORMATION_TOPIC).model_dump(),
            math_card(BOOTSTRAP, MATH_TOPIC).model_dump(),
        ]
    }


@app.get("/agents/orchestrator/.well-known/agent.json")
def orchestrator_agent_card():
    return orchestrator_card(BOOTSTRAP, ORCHESTRATOR_TOPIC).model_dump()


@app.get("/agents/formation/.well-known/agent.json")
def formation_agent_card():
    return formation_card(BOOTSTRAP, FORMATION_TOPIC).model_dump()


@app.get("/agents/math/.well-known/agent.json")
def math_agent_card():
    return math_card(BOOTSTRAP, MATH_TOPIC).model_dump()