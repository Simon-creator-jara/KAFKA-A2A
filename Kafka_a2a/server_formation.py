import os, asyncio
from dotenv import load_dotenv
from a2a.server.tasks import InMemoryTaskStore
from a2a.server.request_handlers.default_request_handler import DefaultRequestHandler
from kafka.app import KafkaServerApp

from a2a_langchain_executor import LangChainA2AExecutor
from lc_agent import run_agent  # tu formation run_agent

async def main():
    load_dotenv()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_FORMATION_TOPIC", "a2a-formation-request")
    group = os.getenv("KAFKA_CONSUMER_GROUP", "a2a-formation-group")

    print("BOOTSTRAP:", bootstrap)
    print("TOPIC:", topic)

    handler = DefaultRequestHandler(
        agent_executor=LangChainA2AExecutor(run_agent),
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