# 🚀 Multi-Agent A2A System with Kafka Orchestrator

A distributed multi-agent architecture using:

-   ✅ A2A Protocol (Agent-to-Agent)
-   ✅ Kafka as transport layer
-   ✅ Agent discovery via AgentCards (HTTP)
-   ✅ LLM-based Orchestrator
-   ✅ Formation Agent
-   ✅ Math Agent

------------------------------------------------------------------------

# 🧠 Architecture Overview

Client\
│\
▼\
Orchestrator (Kafka Topic: a2a-orchestrator-request)\
│\
├──► Formation Agent (a2a-formation-request)\
│\
└──► Math Agent (a2a-math-request)\
│\
▼\
Reply Topic (a2a-reply-satellite-dashboard)\
│\
▼\
Client

------------------------------------------------------------------------

# 📦 Project Structure

    .
    ├── client_orchestrated.py
    ├── server_formation.py
    ├── server_math.py
    ├── orchestrator_kafka_server.py
    ├── router_agent.py
    ├── discovery_server.py
    ├── agent_cards.py
    ├── docker-compose.yml
    ├── .env
    └── README.md

------------------------------------------------------------------------

# 🛠 Installation

## Create Virtual Environment

``` bash
python3 -m venv .venv
source .venv/bin/activate
```

## Install Dependencies

``` bash
pip install aiokafka requests python-dotenv langchain uvicorn fastapi
```

------------------------------------------------------------------------

# 🐳 Kafka Setup

Start Kafka:

``` bash
docker compose up -d
```

Create topics:

``` bash
docker exec -it kafka bash
/opt/kafka/bin/kafka-topics.sh --create --topic a2a-formation-request --bootstrap-server localhost:9092
/opt/kafka/bin/kafka-topics.sh --create --topic a2a-math-request --bootstrap-server localhost:9092
/opt/kafka/bin/kafka-topics.sh --create --topic a2a-orchestrator-request --bootstrap-server localhost:9092
/opt/kafka/bin/kafka-topics.sh --create --topic a2a-reply-satellite-dashboard --bootstrap-server localhost:9092
```

------------------------------------------------------------------------

# ⚙️ Environment Configuration (.env)

    KAFKA_BOOTSTRAP_SERVERS=localhost:9092
    KAFKA_ORCHESTRATOR_TOPIC=a2a-orchestrator-request
    KAFKA_REPLY_TOPIC=a2a-reply-satellite-dashboard
    A2A_DIRECTORY_URL=http://localhost:8000/.well-known/agent.json
    OPENAI_API_KEY=your_api_key_here

------------------------------------------------------------------------

# ▶️ Running the System

Start Discovery Server:

``` bash
uvicorn discovery_server:app --port 8000
```

Start Agents:

``` bash
python server_formation.py
python server_math.py
```

Start Orchestrator:

``` bash
python orchestrator_kafka_server.py
```

Call the system:

``` bash
python client_orchestrated.py "12x(3+2)"
```

------------------------------------------------------------------------

# 🔥 Features

-   Dynamic Agent Discovery
-   Skill-Based Routing
-   LLM Autonomous Orchestration
-   Kafka-Based Messaging
-   Correlation ID Tracking
-   Fully A2A-Compatible


------------------------------------------------------------------------

# 🎯 Final Result

You now have a distributed, discovery-driven, LLM-orchestrated,
Kafka-powered, A2A-compliant multi-agent system.
