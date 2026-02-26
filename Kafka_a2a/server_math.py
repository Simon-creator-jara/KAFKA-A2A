import os, asyncio
from dotenv import load_dotenv
from a2a.server.tasks import InMemoryTaskStore
from a2a.server.request_handlers.default_request_handler import DefaultRequestHandler
from kafka.app import KafkaServerApp

from a2a_langchain_executor import LangChainA2AExecutor
from math_agent import run_math_agent

async def main():
    load_dotenv()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_MATH_TOPIC", "a2a-math-request")
    group = os.getenv("KAFKA_CONSUMER_GROUP", "a2a-math-group")

    print("BOOTSTRAP:", bootstrap)
    print("TOPIC:", topic)

    handler = DefaultRequestHandler(
        agent_executor=LangChainA2AExecutor(run_math_agent),
        task_store=InMemoryTaskStore(),
    )

    app = KafkaServerApp(
        request_handler=handler,
        bootstrap_servers=bootstrap,
        request_topic=topic,
        consumer_group_id=group,
    )
    await app.run()

if __name__ == "__main__":
    asyncio.run(main())