from __future__ import annotations

import asyncio
import json
import os
import uuid
from dotenv import load_dotenv
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

load_dotenv()


def headers_to_dict(headers):
    out = {}
    for k, v in headers or []:
        # key suele venir str/bytes; value suele venir bytes
        kk = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
        if v is None:
            vv = ""
        else:
            vv = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
        out[kk] = vv
    return out


async def main(formation: str = "STAR"):
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    request_topic = os.getenv("KAFKA_ORCHESTRATOR_TOPIC", "a2a-orchestrator-request")

    reply_topic = "a2a-reply-satellite-dashboard"
    correlation_id = f"corr-{uuid.uuid4()}"

    print("Connecting to Kafka:", bootstrap)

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
                    "parts": [{"text": formation}],
                }
            },
            "streaming": False,
        }

        print("Sending request:", formation)

        await producer.send_and_wait(
            request_topic,
            json.dumps(payload).encode("utf-8"),
            headers=[
                ("correlation_id", correlation_id.encode("utf-8")),
                ("reply_topic", reply_topic.encode("utf-8")),
            ],
        )

        print("Waiting for reply...")

        async for msg in consumer:
            h = headers_to_dict(msg.headers)
            if h.get("correlation_id") == correlation_id:
                print("Reply received:")
                print(msg.value.decode("utf-8"))
                break

    finally:
        await producer.stop()
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main("12*(3+1)"))