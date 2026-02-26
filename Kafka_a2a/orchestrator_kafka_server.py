from __future__ import annotations

import asyncio
import json
import os
import uuid
from typing import Dict, Tuple
from urllib.parse import urlparse

import requests
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from dotenv import load_dotenv

from router_agent import choose_skill_llm


def headers_to_dict(headers) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for k, v in headers or []:
        kk = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
        vv = "" if v is None else (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v))
        out[kk] = vv
    return out


def make_headers(correlation_id: str, reply_topic: str):
    return [
        ("correlation_id", correlation_id.encode("utf-8")),
        ("reply_topic", reply_topic.encode("utf-8")),
    ]


def extract_text(payload: dict) -> str:
    msg = (payload.get("params") or {}).get("message") or {}
    parts = msg.get("parts") or []
    for p in parts:
        if isinstance(p, dict) and isinstance(p.get("text"), str):
            return p["text"]
    return ""


def parse_kafka_url(url: str) -> Tuple[str, str]:
    """
    kafka://localhost:9092/a2a-math-request -> ("localhost:9092", "a2a-math-request")
    """
    u = urlparse(url)
    if u.scheme != "kafka":
        raise ValueError(f"Unsupported scheme in agent url: {u.scheme} (url={url})")
    bootstrap = u.netloc
    topic = u.path.lstrip("/")
    if not bootstrap or not topic:
        raise ValueError(f"Invalid kafka url: {url}")
    return bootstrap, topic


class AgentRegistry:
    """
    Reads AgentCards from directory and maps skill -> kafka_url.
    Directory response expected:
      {"agents":[ {"url":"kafka://.../topic","skills":[{"name":"math"}, ...]}, ... ]}
    """
    def __init__(self, directory_url: str):
        self.directory_url = directory_url
        self.skill_to_kafka_url: Dict[str, str] = {}

    def refresh(self) -> None:
        r = requests.get(self.directory_url, timeout=5)
        r.raise_for_status()
        data = r.json()

        agents = data.get("agents") or []
        mapping: Dict[str, str] = {}

        for card in agents:
            kafka_url = card.get("url")
            if not kafka_url:
                continue
            for s in (card.get("skills") or []):
                name = (s.get("name") or "").strip().lower()
                if name:
                    mapping[name] = kafka_url

        if not mapping:
            raise RuntimeError(f"No skills found in directory: {self.directory_url}")

        self.skill_to_kafka_url = mapping

    def available_skills(self) -> list[str]:
        return sorted(self.skill_to_kafka_url.keys())

    def resolve_topic(self, skill_name: str, expected_bootstrap: str) -> str:
        key = skill_name.strip().lower()
        kafka_url = self.skill_to_kafka_url.get(key)
        if not kafka_url:
            raise KeyError(f"Skill not found: {skill_name}")

        bootstrap, topic = parse_kafka_url(kafka_url)
        if bootstrap != expected_bootstrap:
            raise RuntimeError(
                f"Agent bootstrap mismatch for skill '{skill_name}': {bootstrap} != {expected_bootstrap}"
            )
        return topic


async def main():
    load_dotenv()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    orchestrator_topic = os.getenv("KAFKA_ORCHESTRATOR_TOPIC", "a2a-orchestrator-request")
    reply_topic = os.getenv("KAFKA_REPLY_TOPIC", "a2a-reply-satellite-dashboard")

    directory_url = os.getenv("A2A_DIRECTORY_URL", "http://localhost:8002/.well-known/agent.json")

    registry = AgentRegistry(directory_url)
    registry.refresh()
    print("[orchestrator] directory:", directory_url)
    print("[orchestrator] discovered skills:", registry.skill_to_kafka_url)

    router_consumer = AIOKafkaConsumer(
        orchestrator_topic,
        bootstrap_servers=bootstrap,
        group_id="a2a-orchestrator-group",
        auto_offset_reset="latest",
    )

    reply_consumer = AIOKafkaConsumer(
        reply_topic,
        bootstrap_servers=bootstrap,
        group_id=f"a2a-orchestrator-replies-{uuid.uuid4()}",
        auto_offset_reset="latest",
    )

    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)

    await router_consumer.start()
    await reply_consumer.start()
    await producer.start()

    print(f"[orchestrator] listening: {orchestrator_topic}")
    print(f"[orchestrator] replies topic: {reply_topic}")

    pending: Dict[str, str] = {}  # correlation_id -> client_reply_topic

    async def forward_replies():
        async for msg in reply_consumer:
            h = headers_to_dict(msg.headers)
            corr = h.get("correlation_id")
            if not corr or corr not in pending:
                continue

            client_reply = pending.pop(corr)
            await producer.send_and_wait(
                client_reply,
                msg.value,
                headers=make_headers(corr, client_reply),
            )
            print(f"[orchestrator] forwarded reply corr={corr} -> {client_reply}")

    reply_task = asyncio.create_task(forward_replies())

    try:
        async for msg in router_consumer:
            h = headers_to_dict(msg.headers)
            corr = h.get("correlation_id") or f"corr-{uuid.uuid4()}"
            client_reply = h.get("reply_topic") or reply_topic

            try:
                payload = json.loads(msg.value.decode("utf-8"))
            except Exception as e:
                err = {"type": "error", "data": {"error": f"Invalid JSON: {e}"}}
                await producer.send_and_wait(
                    client_reply,
                    json.dumps(err).encode("utf-8"),
                    headers=make_headers(corr, client_reply),
                )
                continue

            user_text = extract_text(payload)

            # ✅ LLM Orchestrator Decision (autónomo)
            skills = registry.available_skills()
            try:
                skill = await choose_skill_llm(user_text, skills)
            except Exception as e:
                # fallback: refresh directory and retry once
                registry.refresh()
                skills = registry.available_skills()
                try:
                    skill = await choose_skill_llm(user_text, skills)
                except Exception as e2:
                    err = {"type": "error", "data": {"error": f"Routing failed: {e2}"}}
                    await producer.send_and_wait(
                        client_reply,
                        json.dumps(err).encode("utf-8"),
                        headers=make_headers(corr, client_reply),
                    )
                    continue

            # Resolve topic via AgentCard (discovery)
            try:
                target_topic = registry.resolve_topic(skill, expected_bootstrap=bootstrap)
            except KeyError:
                registry.refresh()
                target_topic = registry.resolve_topic(skill, expected_bootstrap=bootstrap)

            pending[corr] = client_reply

            # Forward original request to selected agent topic
            await producer.send_and_wait(
                target_topic,
                msg.value,
                headers=make_headers(corr, reply_topic),  # agents reply to common reply_topic
            )

            print(f"[orchestrator] corr={corr} skill={skill} -> {target_topic} | text='{user_text[:80]}'")

    finally:
        reply_task.cancel()
        await router_consumer.stop()
        await reply_consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())