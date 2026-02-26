from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from dotenv import load_dotenv
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

load_dotenv()


def headers_to_dict(headers):
    out = {}
    for k, v in headers or []:
        kk = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
        vv = "" if v is None else (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v))
        out[kk] = vv
    return out


def pick_request_topic(agent_name: str) -> str:
    # Puedes mover esto a .env si quieres
    if agent_name == "math":
        return os.getenv("KAFKA_MATH_TOPIC", "a2a-math-request")
    return os.getenv("KAFKA_FORMATION_TOPIC", "a2a-formation-request")


async def main(agent_name: str, user_text: str):
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    request_topic = pick_request_topic(agent_name)

    # Reply topic: donde tu server (KafkaServerApp) publica los resultados
    reply_topic = os.getenv("KAFKA_REPLY_TOPIC", "a2a-reply-satellite-dashboard")
    correlation_id = f"corr-{uuid.uuid4()}"

    print("Connecting to Kafka:", bootstrap)
    print("Agent:", agent_name)
    print("Request topic:", request_topic)
    print("Reply topic:", reply_topic)

    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)

    consumer = AIOKafkaConsumer(
        reply_topic,
        bootstrap_servers=bootstrap,
        group_id=f"client-{uuid.uuid4()}",
        auto_offset_reset="latest",
    )

    await producer.start()
    await consumer.start()

    try:
        # A2A JSON-RPC request
        payload = {
            "method": "message_send",
            "params": {
                "message": {
                    "message_id": f"msg-{uuid.uuid4()}",
                    "role": "user",
                    "parts": [{"text": user_text}],
                }
            },
            "streaming": False,
        }

        await producer.send_and_wait(
            request_topic,
            json.dumps(payload).encode("utf-8"),
            headers=[
                ("correlation_id", correlation_id.encode("utf-8")),
                ("reply_topic", reply_topic.encode("utf-8")),
            ],
        )

        print("📤 Sent:", user_text)
        print("⏳ Waiting for reply...")

        async for msg in consumer:
            h = headers_to_dict(msg.headers)
            if h.get("correlation_id") == correlation_id:
                print("📥 Reply received:")
                print(msg.value.decode("utf-8"))
                break

    finally:
        await producer.stop()
        await consumer.stop()


if __name__ == "__main__":
    # uso:
    #   python client_kafka_raw.py formation "STAR"
    #   python client_kafka_raw.py math "12*(3+1)"
    agent = (sys.argv[1] if len(sys.argv) > 1 else "formation").strip().lower()
    text = sys.argv[2] if len(sys.argv) > 2 else ("STAR" if agent == "formation" else "12*(3+1)")
    asyncio.run(main(agent, text))