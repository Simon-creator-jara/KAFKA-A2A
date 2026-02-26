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
        vv = "" if v is None else (
            v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
        )
        out[kk] = vv
    return out


async def main(user_text: str):
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    # 🔥 Siempre llamamos al ORCHESTRATOR
    request_topic = os.getenv(
        "KAFKA_ORCHESTRATOR_TOPIC",
        "a2a-orchestrator-request"
    )

    reply_topic = os.getenv(
        "KAFKA_REPLY_TOPIC",
        "a2a-reply-satellite-dashboard"
    )

    correlation_id = f"corr-{uuid.uuid4()}"

    print("Connecting to Kafka:", bootstrap)
    print("Calling orchestrator topic:", request_topic)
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

        print("📤 Sent to orchestrator:", user_text)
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
    if len(sys.argv) > 1:
        text = sys.argv[1]
    else:
        text = "STAR"

    asyncio.run(main(text))