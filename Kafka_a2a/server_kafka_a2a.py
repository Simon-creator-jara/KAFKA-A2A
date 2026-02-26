from __future__ import annotations

import os
import asyncio
import logging
from dotenv import load_dotenv

from a2a.server.tasks import InMemoryTaskStore
from a2a.server.request_handlers.default_request_handler import DefaultRequestHandler
from kafka.app import KafkaServerApp

from lc_agent import run_agent
from a2a_langchain_executor import LangChainA2AExecutor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def create_kafka_server() -> KafkaServerApp:
    load_dotenv()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    request_topic = os.getenv("KAFKA_REQUEST_TOPIC")
    consumer_group_id = os.getenv("KAFKA_CONSUMER_GROUP")

    print("BOOTSTRAP:", bootstrap)
    print("TOPIC:", request_topic)

    task_store = InMemoryTaskStore()

    agent_executor = LangChainA2AExecutor(run_agent)

    logic_handler = DefaultRequestHandler(
        agent_executor=agent_executor,
        task_store=task_store,
    )

    server = KafkaServerApp(
        request_handler=logic_handler,
        bootstrap_servers=bootstrap,
        request_topic=request_topic,
        consumer_group_id=consumer_group_id,
    )

    return server


async def main():
    server = await create_kafka_server()
    await server.run()


if __name__ == "__main__":
    asyncio.run(main())