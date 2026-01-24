# YetAnotherKafka v2.0

**A Distributed Message Streaming Platform built with Python AsyncIO**

YetAnotherKafka (YAK) is a Kafka-like distributed messaging system built from scratch using Python's asyncio. Originally a simple PES University project (~200 lines), it's been completely rewritten with 3,000+ lines of production-quality code featuring partitioning, replication, and container orchestration.

> 📖 **For detailed implementation docs, see [IMPLEMENTATION.md](IMPLEMENTATION.md)**

---

## ✨ Features

### Core Capabilities
- ✅ **Fully Async I/O** - Built on Python asyncio for high concurrency
- ✅ **3-Broker Cluster** - Distributed architecture with automatic failover
- ✅ **Partitioning** - Hash-based message distribution (3 partitions per topic)
- ✅ **Replication** - 2-factor replication with ISR (In-Sync Replica) tracking
- ✅ **Offset Management** - Persistent consumer offsets with auto-commit
- ✅ **Docker Compose** - Complete containerized deployment
- ✅ **Web Dashboard** - Real-time monitoring with WebSocket updates
- ✅ **REST API** - Full HTTP API for all operations
- ✅ **CLI Tool** - Rich terminal interface

### What You Can Do
- Publish messages to topics with guaranteed delivery
- Consume messages with automatic offset tracking
- Scale horizontally with multiple brokers
- Replay messages from any offset
- Monitor cluster health in real-time
- Create/manage producers and consumers dynamically

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+ (for CLI)
- Make (optional)

### 1. Start the Cluster

```bash
# Clone the repository
git clone <repository-url>
cd YetAnotherKafka

# Build images
make build
make build-clients

# Start cluster (Zookeeper + 3 Brokers + Orchestrator)
make up

# View logs
make logs
```

### 2. Access the Dashboard

Open http://localhost:8000 in your browser

The dashboard lets you:
- Create producers and consumers
- View active containers
- Monitor topics and messages
- Stop containers

### 3. Use the CLI

```bash
# Install CLI
pip install -e .

# Create a producer
yak producer my-topic

# Create a consumer (in another terminal)
yak consumer my-topic

# List containers
yak ps

# View topics
yak topics

# Show stats
yak stats
```

### 4. Or Use the REST API

```bash
# Create producer
curl -X POST http://localhost:8000/api/producer/create \
  -H "Content-Type: application/json" \
  -d '{"topic": "events"}'

# Create consumer
curl -X POST http://localhost:8000/api/consumer/create \
  -H "Content-Type: application/json" \
  -d '{"topic": "events", "from_beginning": true}'

# List containers
curl http://localhost:8000/api/containers | jq
```

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────┐
│            YetAnotherKafka Cluster           │
│                                              │
│  ┌──────────┐     ┌────────────────────┐   │
│  │Zookeeper │────▶│  Broker Cluster    │   │
│  │          │     │  ┌─────────────┐   │   │
│  └──────────┘     │  │ Broker-1    │   │   │
│                   │  │ (Leader)    │   │   │
│                   │  ├─────────────┤   │   │
│  ┌──────────┐     │  │ Broker-2    │   │   │
│  │Orchestr- │     │  │ (Replica)   │   │   │
│  │ator API  │     │  ├─────────────┤   │   │
│  │+ Dashboard│    │  │ Broker-3    │   │   │
│  └──────────┘     │  │ (Replica)   │   │   │
│                   │  └─────────────┘   │   │
│                   └────────────────────┘   │
│                                              │
│  ┌────────────────────────────────────┐    │
│  │  Ephemeral Containers (Dynamic)    │    │
│  │  ┌──────┐ ┌──────┐ ┌────────┐      │    │
│  │  │Prod-1│ │Prod-2│ │Consumer│ ...  │    │
│  │  └──────┘ └──────┘ └────────┘      │    │
│  └────────────────────────────────────┘    │
└─────────────────────────────────────────────┘
```

### Components

| Component | Port | Description |
|-----------|------|-------------|
| **Zookeeper** | 6969 | Cluster coordination and leader election |
| **Broker-1** | 4200 | Message broker (partition leader) |
| **Broker-2** | 4201 | Message broker (replica) |
| **Broker-3** | 4202 | Message broker (replica) |
| **Orchestrator** | 8000 | REST API + Web Dashboard |

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| **Language** | Python 3.11+ |
| **Async Runtime** | asyncio, aiofiles |
| **Serialization** | JSON with Pydantic |
| **Web Framework** | FastAPI + Uvicorn |
| **WebSocket** | websockets |
| **CLI** | Click + Rich |
| **Containers** | Docker + Docker Compose |
| **Container SDK** | Docker SDK for Python |

---

## 📖 Documentation

- **[IMPLEMENTATION.md](IMPLEMENTATION.md)** - Complete technical documentation
  - Detailed architecture breakdown
  - Code explanations for every module
  - Data flow examples
  - Design decisions
  - Performance characteristics

- **[QUICKSTART.md](QUICKSTART.md)** - 3-minute quickstart guide

---

## 🎯 Use Cases

### Learning
- Understand distributed systems concepts
- Learn async programming patterns
- Study replication and partitioning
- Explore containerization

### Development
- Local message broker for microservices
- Event-driven architecture testing
- Stream processing experiments
- Integration testing

### Small-Scale Production
- Internal messaging for small teams
- Log aggregation
- Event streaming (non-critical)
- IoT data collection

---

## 📊 Example Usage

### Send Messages (Producer)

```python
from src.producer.producer_client import ProducerClient

async def main():
    producer = ProducerClient(topic="events", broker_host="localhost")
    await producer.connect()
    
    # Send message
    await producer.send(
        value={"user": "alice", "action": "login"},
        key="alice"  # Messages with same key go to same partition
    )
    
    await producer.close()
```

### Receive Messages (Consumer)

```python
from src.consumer.consumer_client import ConsumerClient

def process_message(message):
    print(f"Received: {message.value}")

async def main():
    consumer = ConsumerClient(
        topic="events",
        consumer_id="my-consumer",
        broker_host="localhost"
    )
    
    await consumer.connect()
    await consumer.subscribe(from_beginning=True)
    await consumer.consume(process_message)  # Blocks until stopped
    await consumer.close()
```

---

## 🎮 CLI Commands

```bash
# Container Management
yak producer <topic>              # Create producer
yak consumer <topic>              # Create consumer
yak ps                            # List containers
yak stop <container_id>           # Stop container
yak logs <container_id>           # View logs

# Monitoring
yak topics                        # List all topics
yak stats                         # Cluster statistics
```

---

## 🌐 REST API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Web dashboard |
| `/api/health` | GET | Health check |
| `/api/producer/create` | POST | Create producer container |
| `/api/consumer/create` | POST | Create consumer container |
| `/api/containers` | GET | List active containers |
| `/api/topics` | GET | List topics |
| `/api/container/stop` | POST | Stop container |
| `/api/container/{id}/logs` | GET | Get container logs |
| `/api/stats` | GET | Cluster statistics |
| `/ws` | WebSocket | Real-time updates |

---

## 🔧 Configuration

Edit `config.yaml` to customize behavior:

```yaml
cluster:
  brokers:
    count: 3                    # Number of brokers
    replication_factor: 2       # Replicas per partition

topics:
  default_partitions: 3         # Partitions per topic
  auto_create: true             # Auto-create topics

consumer:
  auto_commit: true             # Enable auto-commit
  auto_commit_interval: 5       # Commit interval (seconds)

storage:
  data_dir: /data/topics        # Message storage
  offset_dir: /data/offsets     # Consumer offsets
```

---

## 📈 What's Implemented vs Not

### ✅ Fully Implemented
- Async I/O with asyncio
- 3-broker cluster with Zookeeper
- Partitioning (hash-based)
- Replication (2-factor with ISR)
- Persistent offset management
- Auto-commit and manual commit
- Docker Compose orchestration
- REST API (9 endpoints)
- Web dashboard with WebSocket
- CLI tool

### ⚠️ Not Yet Implemented
- Consumer groups (multi-consumer rebalancing)
- Message compression
- TLS/SSL encryption
- Authentication/authorization
- Transactions (exactly-once semantics)
- Schema registry
- Comprehensive test suite

---

## 🧪 Development

### Running Without Docker

```bash
# Install dependencies
pip install -r requirements.txt

# Start Zookeeper
python -m src.zookeeper.zookeeper_server

# Start Brokers (in separate terminals)
BROKER_ID=0 python -m src.broker.broker_server
BROKER_ID=1 python -m src.broker.broker_server
BROKER_ID=2 python -m src.broker.broker_server

# Start Orchestrator
python -m src.orchestrator.api

# Create clients
python -m src.producer.producer_client my-topic
python -m src.consumer.consumer_client my-topic
```

### Project Structure

```
YetAnotherKafka/
├── src/
│   ├── broker/           # Broker implementation
│   ├── zookeeper/        # Coordination service
│   ├── orchestrator/     # Container management + API
│   ├── producer/         # Producer client
│   ├── consumer/         # Consumer client
│   ├── common/           # Shared utilities
│   └── ui/               # Web dashboard
├── docker/               # Dockerfiles
├── old_version/          # Original 2022 code
├── config.yaml           # Configuration
├── docker-compose.yml    # Cluster orchestration
└── requirements.txt      # Dependencies
```

---

## 🤝 Contributing

Contributions welcome! See [IMPLEMENTATION.md](IMPLEMENTATION.md) for detailed code documentation.

### Development Setup

```bash
# Clone and install
git clone <repository-url>
cd YetAnotherKafka
pip install -e ".[dev]"

# Run tests (once implemented)
pytest tests/
```

---

## 📜 License

MIT License - See LICENSE file for details

---

## 🎓 Learning Resources

- [IMPLEMENTATION.md](IMPLEMENTATION.md) - Deep dive into the code
- [Apache Kafka Docs](https://kafka.apache.org/documentation/) - Inspiration
- [Python AsyncIO](https://docs.python.org/3/library/asyncio.html) - Async programming
- [Docker Documentation](https://docs.docker.com/) - Containerization

---

## 🙏 Credits

- **Original Project**: PES University Big Data Course (2022)
- **v2.0 Rewrite**: Complete modernization with async, clustering, and containers

---

## 🚦 Status

**Current Version**: 2.0.0  
**Status**: ✅ Fully functional for development and learning  
**Production Ready**: ⚠️ Not recommended (no auth, TLS, or comprehensive tests)

---

## 📞 Support

- **Issues**: [GitHub Issues](https://github.com/yourusername/YetAnotherKafka/issues)
- **Documentation**: See [IMPLEMENTATION.md](IMPLEMENTATION.md)
- **Questions**: Open a discussion or issue

---

**Built with ❤️ to learn distributed systems**

*Transform a simple project into a sophisticated distributed platform*
