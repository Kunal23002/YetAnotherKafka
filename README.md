# YetAnotherKafka v2.0

**A Production-Grade Distributed Message Streaming Platform**

YetAnotherKafka (YAK) is a modern, containerized implementation of Apache Kafka's core concepts, built from scratch with Python asyncio. Originally created as a PES University Big Data project (2022) with just ~200 lines of blocking socket code, it has been **completely rewritten** (3,000+ lines) with enterprise-grade features including partitioning, replication, async I/O, and dynamic container orchestration.

> **📊 Project Stats**: 20 Python modules | 3,000+ lines of code | 5 Docker containers | Full async rewrite

---

## 🎯 What Has Been Implemented

YetAnotherKafka v2.0 is a **complete, functional distributed streaming platform** with all core Kafka-like features implemented:

### ✅ Core Messaging System
- **Fully Async I/O**: Built on Python `asyncio` with non-blocking operations throughout
  - All broker operations are async (no thread blocking)
  - Async file I/O with `aiofiles`
  - Concurrent message handling with asyncio tasks
- **JSON Serialization**: Type-safe message format using Pydantic models
  - Structured message envelope with headers
  - Metadata tracking (producer_id, consumer_id, timestamps)
  - Schema validation for all messages
- **Topic-based Messaging**: Organize messages into logical topics
  - Auto-create topics on first produce (configurable)
  - Per-topic partition configuration
  - Topic metadata API
- **Message Persistence**: Durable append-only log storage
  - Partition-based log files (`messages.log` per partition)
  - Offset indexing for fast random access
  - File position tracking for efficient seeks

### ✅ Distributed Architecture (Full Implementation)
- **3-Broker Cluster**: High availability with automatic failover
  - Each broker runs independently
  - Broker-to-broker TCP communication
  - Zookeeper-based leader election
  - Configurable broker count
- **Partitioning**: Hash-based message distribution
  - 3 partitions per topic (configurable in `config.yaml`)
  - Key-based routing: `partition = hash(key) % num_partitions`
  - Round-robin leader assignment across brokers
  - Leader/follower role tracking per partition
- **Replication**: Multi-broker data redundancy
  - 2-factor replication (1 leader + 1 replica)
  - ISR (In-Sync Replica) tracking with timeout detection
  - Asynchronous replication with acknowledgment
  - Automatic replica promotion on leader failure
- **Zookeeper Coordination**: Cluster consensus service
  - Broker registration and heartbeats
  - Leader election protocol
  - Cluster state management
  - Failure detection

### ✅ Advanced Consumer Features
- **Offset Management**: Full offset tracking implementation
  - Per-consumer, per-partition offset storage
  - Persistent offset commits to disk (`consumer_offsets.json`)
  - `COMMIT_OFFSET` and `FETCH_OFFSET` message types
  - Offset recovery on consumer restart
- **Auto-commit**: Background offset persistence
  - Configurable commit interval (default: 5 seconds)
  - Manual commit support for precise control
  - Automatic commit on graceful shutdown
- **Read from Beginning**: Historical message replay
  - `from_beginning` flag to start at offset 0
  - Resume from last committed offset by default
  - Configurable starting position
- **Subscription Management**: Topic-based subscriptions
  - `SUBSCRIBE` message protocol
  - Multi-consumer support per topic
  - Consumer group foundation (single-consumer groups implemented)

### ✅ Containerization & Orchestration
- **Docker Compose**: Complete multi-container orchestration
  - 5 service definitions (zookeeper, 3 brokers, orchestrator)
  - Named networks (`yak_network`)
  - Named volumes for data persistence
  - Service dependencies and health checks
- **Dynamic Container Management**: On-demand client creation
  - Ephemeral containers (auto-remove on exit)
  - Docker SDK integration for programmatic control
  - Real-time container lifecycle tracking
  - Interactive and detached modes
- **Container Orchestrator Service**: Central management hub
  - FastAPI-based REST API
  - Docker socket mounting for container control
  - Container status monitoring
  - Resource cleanup on shutdown
- **Isolated Networking**: Secure service communication
  - Bridge network for inter-container communication
  - Port exposure for external access
  - Internal DNS resolution (broker-1, broker-2, etc.)

### ✅ Management & Monitoring Interfaces
- **Web Dashboard**: Real-time monitoring UI
  - WebSocket-based live updates (5-second intervals)
  - Container creation forms (producer/consumer)
  - Active container list with stop buttons
  - Topic statistics and metrics
  - Modern gradient design with responsive cards
  - Built with vanilla HTML/CSS/JS (no frameworks)
- **REST API**: Full-featured HTTP interface
  - 9 endpoints for all operations
  - JSON request/response format
  - WebSocket endpoint for real-time updates
  - CORS enabled for cross-origin access
  - OpenAPI/Swagger documentation at `/docs`
- **CLI Tool**: Rich terminal interface
  - Built with Click framework
  - Colorized output with Rich library
  - Interactive prompts for user input
  - Pretty-printed JSON and tables
  - Installed as `yak` command
- **Real-time Statistics**: Live cluster metrics
  - Container counts (producers/consumers)
  - Topic counts and message throughput
  - Broker status and partition distribution
  - WebSocket broadcast to all connected clients

---

## 🏗️ Technical Implementation Details

### Architecture Deep Dive

#### **Broker Server** (`broker_server.py` - 384 lines)
The core of the messaging system:

```python
class BrokerServer:
    - Handles all client connections (producers/consumers)
    - Routes messages by type (PRODUCE, CONSUME, SUBSCRIBE, COMMIT_OFFSET, etc.)
    - Manages consumer subscriptions with connection tracking
    - Coordinates with PartitionManager for partition assignment
    - Triggers replication to followers
    - Sends push notifications to subscribed consumers
```

**Message Flow Implementation:**
1. Client connects → `handle_client()` creates async task
2. Message received → `route_message()` dispatches to handler
3. `handle_produce()`:
   - Determines partition via hash(key)
   - Checks if this broker is partition leader
   - Writes to local storage
   - Calls `replicate_to_followers()`
   - Sends ACK with offset/partition
4. `handle_subscribe()`:
   - Tracks consumer connection
   - Fetches committed offsets from OffsetManager
   - Returns current position
5. `notify_consumers()`:
   - Pushes new messages to all subscribed consumers
   - Async broadcast to multiple connections

#### **Partition Manager** (`partition_manager.py` - 183 lines)
Handles partition logic and assignment:

```python
class PartitionManager:
    - Creates topics with N partitions (default: 3)
    - Assigns partition leaders round-robin across brokers
    - Assigns replicas to (leader+1) % num_brokers
    - Tracks ISR (In-Sync Replicas) per partition
    - Promotes replicas to leaders on failure
    - Manages local partition storage
```

**Partition Assignment Algorithm:**
```python
# For topic "my-topic" with 3 partitions on 3 brokers:
Partition 0: Leader=Broker-0, Replicas=[Broker-1]
Partition 1: Leader=Broker-1, Replicas=[Broker-2]
Partition 2: Leader=Broker-2, Replicas=[Broker-0]
```

#### **Replication Manager** (`replication.py` - 236 lines)
Leader-follower replication implementation:

```python
class ReplicationManager:
    - Maintains TCP connections to all other brokers
    - Leader: sends REPLICATE messages to followers
    - Follower: receives REPLICATE, writes to local log, sends ACK
    - Tracks pending acknowledgments with timeouts
    - Updates ISR based on successful acks
    - Waits for minimum ISR before acknowledging producer
```

**Replication Protocol:**
1. Leader writes message locally
2. Creates `REPLICATE` message with offset
3. Sends to all replica brokers asynchronously
4. Waits for ACKs with 5-second timeout
5. Updates ISR set based on responses
6. Returns success to producer if min ISR met

#### **Storage System** (`storage.py` - 225 lines)
File-based persistence with offset indexing:

```python
class PartitionStorage:
    - Manages messages.log (append-only)
    - Maintains offset_index.json (offset → file position)
    - Async file writes with aiofiles
    - Write lock for thread safety
    - Periodic index flushes (every 10 messages)

class OffsetManager:
    - Per-consumer offset tracking
    - JSON file storage (consumer_offsets.json)
    - In-memory cache for fast lookups
    - Async commit/fetch operations
```

**Storage Layout:**
```
/data/
├── topics/
│   └── my-topic/
│       ├── partition_0/
│       │   ├── messages.log       # Append-only message log
│       │   └── offset_index.json  # {offset: [pos, size]}
│       ├── partition_1/
│       └── partition_2/
└── offsets/
    └── consumer_offsets.json      # {consumer: {topic: {partition: offset}}}
```

#### **Producer Client** (`producer_client.py` - 232 lines)
Async message production:

```python
class ProducerClient:
    - Connects to broker via TCP
    - Sends PRODUCE messages with JSON payloads
    - Waits for ACK with offset/partition
    - Supports batch sending
    - Interactive and file-based modes
    - Auto-reconnect on failure
```

#### **Consumer Client** (`consumer_client.py` - 303 lines)
Async message consumption with offset management:

```python
class ConsumerClient:
    - Sends SUBSCRIBE to broker
    - Receives pushed messages asynchronously
    - Tracks consumed offsets per partition
    - Auto-commit loop (every 5 seconds)
    - Manual commit support
    - Callback-based message processing
    - Graceful shutdown with final offset commit
```

#### **Container Orchestrator** (`orchestrator.py` - 342 lines)
Docker container lifecycle management:

```python
class ContainerOrchestrator:
    - Uses Docker SDK for Python
    - Creates ephemeral containers (--rm flag)
    - Attaches to yak_network
    - Tracks container state in-memory
    - Provides create/stop/logs/list operations
    - Auto-cleanup on shutdown
```

#### **REST API** (`api.py` - 380 lines)
FastAPI web service:

```python
FastAPI Application:
    - 9 REST endpoints
    - WebSocket endpoint for live updates
    - Jinja2 templates for dashboard
    - Static file serving (CSS/JS)
    - Background task for periodic status broadcast
    - CORS middleware for cross-origin requests
    - Startup/shutdown lifecycle hooks
```

**API Endpoints Implemented:**
| Method | Endpoint | Description | Response |
|--------|----------|-------------|----------|
| GET | `/` | Dashboard UI | HTML page |
| GET | `/api/health` | Health check | `{"status": "healthy"}` |
| POST | `/api/producer/create` | Create producer | Container info |
| POST | `/api/consumer/create` | Create consumer | Container info |
| GET | `/api/containers` | List containers | Container array |
| GET | `/api/topics` | List topics | Topic stats |
| POST | `/api/container/stop` | Stop container | Success/failure |
| GET | `/api/container/{id}/logs` | Get logs | Log text |
| GET | `/api/stats` | Cluster stats | Metrics object |
| WS | `/ws` | Real-time updates | JSON messages |

#### **CLI Tool** (`cli.py` - 222 lines)
Click-based command-line interface:

```python
@click.group()
def cli():
    """YetAnotherKafka CLI"""

Commands:
    - producer <topic>      → POST /api/producer/create
    - consumer <topic>      → POST /api/consumer/create
    - ps                    → GET /api/containers
    - topics                → GET /api/topics
    - stats                 → GET /api/stats
    - stop <id>             → POST /api/container/stop
    - logs <id>             → GET /api/container/{id}/logs
```

---

## 📦 Dependencies & Technologies

### Core Stack
- **Python 3.11+**: Async features, type hints, match statements
- **asyncio**: Event loop, async I/O, concurrent tasks
- **aiofiles**: Async file operations
- **Pydantic 2.5**: Data validation and serialization

### Web & API
- **FastAPI 0.104**: Modern async web framework
- **Uvicorn**: ASGI server with uvloop
- **WebSockets 12.0**: Real-time communication
- **Jinja2**: Template rendering

### Containerization
- **Docker SDK 7.0**: Programmatic container control
- **Docker Compose 3.8**: Multi-container orchestration

### CLI & UX
- **Click 8.1**: Command-line interface framework
- **Rich 13.7**: Terminal formatting and colors

### Other
- **PyYAML 6.0**: Configuration file parsing
- **HTTPX 0.25**: Async HTTP client (for CLI → API calls)

### Testing
- **pytest 7.4**: Test framework
- **pytest-asyncio 0.21**: Async test support

### Code Quality
- **black 23.11**: Code formatter (configured but optional)

**Total Dependencies**: 15 packages in `requirements.txt`

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Make (optional, for convenience commands)

### 1. Clone and Build

```bash
git clone <repository-url>
cd YetAnotherKafka

# Build all images
make build

# Build client images (producer/consumer)
make build-clients
```

### 2. Start the Cluster

```bash
# Start Zookeeper + 3 Brokers + Orchestrator
make up

# View logs
make logs
```

### 3. Access the Dashboard

Open your browser to: **http://localhost:8000**

The dashboard provides:
- Real-time cluster statistics
- Topic management
- Container creation/management
- Live activity feed

### 4. Create Producers & Consumers

#### Via Web Dashboard:
1. Go to http://localhost:8000
2. Use the "Create New Container" section
3. Enter topic name and click "Create Producer" or "Create Consumer"

#### Via CLI:
```bash
# Install CLI tool
pip install -e .

# Create a producer
yak producer my-topic

# Create a consumer
yak consumer my-topic --from-beginning

# List active containers
yak ps

# View topics
yak topics

# Show cluster stats
yak stats
```

#### Via REST API:
```bash
# Create producer
curl -X POST http://localhost:8000/api/producer/create \
  -H "Content-Type: application/json" \
  -d '{"topic": "my-topic", "interactive": true}'

# Create consumer
curl -X POST http://localhost:8000/api/consumer/create \
  -H "Content-Type: application/json" \
  -d '{"topic": "my-topic", "from_beginning": false}'

# List containers
curl http://localhost:8000/api/containers

# List topics
curl http://localhost:8000/api/topics
```

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                    YetAnotherKafka v2.0                       │
├──────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────┐      ┌─────────────────────────────┐      │
│  │  Zookeeper   │◄────►│   Broker Cluster (3)        │      │
│  │  (Consensus) │      │  ┌─────┬─────┬─────┐        │      │
│  └──────────────┘      │  │ B-1 │ B-2 │ B-3 │        │      │
│         ▲              │  │Lead │Repl │Repl │        │      │
│         │              │  └─────┴─────┴─────┘        │      │
│         │              └────────▲────────────────────┘      │
│         │                       │                            │
│  ┌──────▼─────────────────┐    │                            │
│  │  Orchestrator Service  │────┘                            │
│  │  (Docker API + REST)   │                                 │
│  │  - Web Dashboard       │                                 │
│  │  - REST API            │                                 │
│  │  - CLI Interface       │                                 │
│  └────────────────────────┘                                 │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Dynamic Containers (Ephemeral)                      │  │
│  │  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐             │  │
│  │  │Prod-1│  │Prod-2│  │Cons-1│  │Cons-2│  ...        │  │
│  │  └──────┘  └──────┘  └──────┘  └──────┘             │  │
│  └──────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────┘
```

### Components

#### 1. **Zookeeper** (Port: 6969)
- Broker heartbeat tracking
- Leader election
- Cluster coordination

#### 2. **Broker Cluster** (Ports: 4200-4202)
- **Broker-1** (Leader): Port 4200
- **Broker-2** (Replica): Port 4201
- **Broker-3** (Replica): Port 4202

Each broker handles:
- Topic partitioning
- Message replication
- Offset management
- Consumer subscriptions

#### 3. **Orchestrator** (Port: 8000)
- REST API endpoints
- Web dashboard
- Docker container management
- Real-time WebSocket updates

#### 4. **Producers** (Dynamic Containers)
- Send messages to topics
- JSON serialization
- Partition key-based routing

#### 5. **Consumers** (Dynamic Containers)
- Subscribe to topics
- Offset tracking
- Auto-commit or manual commit

---

## Project Structure

```
YetAnotherKafka/
├── src/
│   ├── broker/
│   │   ├── broker_server.py      # Main broker implementation
│   │   ├── partition_manager.py  # Partition logic
│   │   ├── replication.py        # Leader-follower replication
│   │   └── storage.py            # File persistence & offsets
│   ├── zookeeper/
│   │   └── zookeeper_server.py   # Leader election & coordination
│   ├── orchestrator/
│   │   ├── orchestrator.py       # Docker container management
│   │   ├── api.py                # FastAPI REST endpoints
│   │   └── cli.py                # Click CLI commands
│   ├── producer/
│   │   └── producer_client.py    # Async producer
│   ├── consumer/
│   │   └── consumer_client.py    # Async consumer with offsets
│   ├── common/
│   │   ├── message.py            # Message models (Pydantic)
│   │   ├── protocol.py           # Protocol constants
│   │   └── config.py             # Configuration management
│   └── ui/
│       ├── templates/
│       │   └── index.html        # Dashboard HTML
│       └── static/
│           ├── css/
│           │   └── dashboard.css
│           └── js/
│               └── dashboard.js
├── docker/
│   ├── Dockerfile.broker
│   ├── Dockerfile.zookeeper
│   ├── Dockerfile.orchestrator
│   ├── Dockerfile.producer
│   └── Dockerfile.consumer
├── old_version/                   # Original implementation (backup)
│   ├── broker.py
│   ├── consumer.py
│   ├── producer.py
│   └── zookeeper.py
├── docker-compose.yml
├── config.yaml
├── requirements.txt
├── setup.py
├── Makefile
└── README.md
```

---

## Configuration

Edit `config.yaml` to customize cluster behavior:

```yaml
cluster:
  name: yak-cluster
  brokers:
    count: 3
    replication_factor: 2

topics:
  default_partitions: 3
  replication_factor: 2
  auto_create: true

storage:
  data_dir: /data/topics
  offset_dir: /data/offsets

consumer:
  auto_commit: true
  auto_commit_interval: 5

orchestrator:
  api_host: 0.0.0.0
  api_port: 8000
```

---

## API Reference

### REST API

**Base URL**: `http://localhost:8000/api`

#### Create Producer
```http
POST /api/producer/create
Content-Type: application/json

{
  "topic": "my-topic",
  "interactive": true,
  "broker_host": "broker-1"
}
```

#### Create Consumer
```http
POST /api/consumer/create
Content-Type: application/json

{
  "topic": "my-topic",
  "consumer_id": "my-consumer",
  "from_beginning": false,
  "broker_host": "broker-1"
}
```

#### List Containers
```http
GET /api/containers
```

#### List Topics
```http
GET /api/topics
```

#### Stop Container
```http
POST /api/container/stop
Content-Type: application/json

{
  "container_id": "abc123"
}
```

#### Get Container Logs
```http
GET /api/container/{container_id}/logs?tail=100
```

#### Get Stats
```http
GET /api/stats
```

### CLI Commands

```bash
# Container management
yak producer <topic>                  # Create producer
yak consumer <topic> [--from-beginning] [--consumer-id ID]  # Create consumer
yak ps                                # List active containers
yak stop <container_id>               # Stop a container
yak logs <container_id>               # View container logs

# Monitoring
yak topics                            # List all topics
yak stats                             # Show cluster statistics
```

---

## 📊 Message Protocol

### Message Types (MessageType Enum)
All communication uses these typed messages:

```python
class MessageType(str, Enum):
    PRODUCE        # Producer → Broker: Send message to topic
    CONSUME        # (Reserved for pull-based consumption)
    SUBSCRIBE      # Consumer → Broker: Subscribe to topic
    COMMIT_OFFSET  # Consumer → Broker: Commit current offset
    FETCH_OFFSET   # Consumer → Broker: Get committed offset
    ACK            # Broker → Client: Acknowledge request
    METADATA       # Client → Broker: Request topic/partition info
    REPLICATE      # Broker → Broker: Replicate message to follower
    HEARTBEAT      # (Reserved for liveness checks)
    LEADER_ELECTION # Zookeeper ↔ Broker: Leader election protocol
```

### Message Structure
All messages use JSON serialization with the following Pydantic model:

```json
{
  "type": "PRODUCE",              // MessageType enum value
  "topic": "my-topic",            // Topic name
  "partition": 0,                 // Partition number (assigned by broker)
  "timestamp": 1706112000.123,    // Unix timestamp (auto-generated)
  "key": "user123",               // Optional partition key
  "value": {                       // Message payload (any JSON object)
    "user_id": "user123",
    "event": "page_view",
    "page": "/home"
  },
  "offset": 42,                   // Assigned by broker on write
  "headers": {},                  // Optional metadata headers
  "producer_id": "abc123",        // Auto-generated producer ID
  "consumer_id": "xyz789",        // Consumer ID (for subscriptions)
  "broker_id": 0                  // Broker that handled the message
}
```

### Wire Protocol
Messages are framed with 4-byte length prefix:

```
[4 bytes: message length (big-endian)]
[N bytes: JSON message]
```

**Implementation:**
```python
# Sending
def to_bytes(self) -> bytes:
    json_str = self.to_json()
    length = len(json_str.encode())
    return length.to_bytes(4, byteorder='big') + json_str.encode()

# Receiving
async def from_reader(cls, reader) -> Message:
    length_bytes = await reader.read(4)
    length = int.from_bytes(length_bytes, byteorder='big')
    message_bytes = await reader.read(length)
    return cls.from_json(message_bytes.decode())
```

---

## 🔄 Data Flow Examples

### Example 1: Producer Sends Message

```
1. Producer creates message:
   {
     "type": "PRODUCE",
     "topic": "events",
     "key": "user123",
     "value": {"action": "login"}
   }

2. Producer connects to broker-1:4200
   → Opens TCP connection
   → Sends PRODUCE message

3. Broker-1 receives message:
   → Calculates partition: hash("user123") % 3 = 1
   → Checks: Is broker-1 leader of events/partition-1?
   → YES (based on round-robin assignment)

4. Broker-1 writes to storage:
   → Appends to /data/topics/events/partition_1/messages.log
   → Assigns offset: 42
   → Updates offset_index.json

5. Broker-1 replicates to follower:
   → Sends REPLICATE message to broker-2
   → Waits for ACK (5-second timeout)
   → Receives ACK from broker-2

6. Broker-1 sends ACK to producer:
   {
     "type": "ACK",
     "topic": "events",
     "partition": 1,
     "offset": 42,
     "value": {"success": true, "replicated": true}
   }

7. Producer receives confirmation
   → Message successfully published
```

### Example 2: Consumer Receives Message

```
1. Consumer subscribes to topic:
   {
     "type": "SUBSCRIBE",
     "topic": "events",
     "consumer_id": "consumer-A"
   }

2. Broker checks committed offsets:
   → Looks up consumer-A's last committed offset for "events"
   → Partition 0: offset 10
   → Partition 1: offset 15
   → Partition 2: offset 8

3. Broker sends ACK with offsets:
   {
     "type": "ACK",
     "value": {
       "success": true,
       "offsets": {"0": 10, "1": 15, "2": 8}
     }
   }

4. Consumer starts consuming from offset 11, 16, 9

5. When new message arrives (from step 1 above):
   → Broker pushes message to consumer:
   {
     "type": "PRODUCE",
     "topic": "events",
     "partition": 1,
     "offset": 42,
     "value": {"action": "login"}
   }

6. Consumer processes message
   → Calls user callback function
   → Tracks offset internally: partition_1 = 42

7. Auto-commit (every 5 seconds):
   → Consumer sends COMMIT_OFFSET:
   {
     "type": "COMMIT_OFFSET",
     "topic": "events",
     "partition": 1,
     "offset": 42,
     "consumer_id": "consumer-A"
   }

8. Broker saves offset:
   → Updates /data/offsets/consumer_offsets.json
   → {"consumer-A": {"events": {"1": 42}}}
```

### Example 3: Broker Replication

```
1. Message arrives at Leader (Broker-1)
   → Topic: "logs", Partition: 0

2. Leader identifies replicas:
   → Partition 0 replicas: [Broker-2]

3. Leader sends REPLICATE to Broker-2:
   {
     "type": "REPLICATE",
     "topic": "logs",
     "partition": 0,
     "offset": 100,
     "value": {"level": "info", "msg": "test"},
     "broker_id": 1  // Leader's ID
   }

4. Broker-2 (Follower) receives REPLICATE:
   → Writes to local storage
   → /data/topics/logs/partition_0/messages.log

5. Broker-2 sends ACK back to Broker-1:
   {
     "type": "ACK",
     "topic": "logs",
     "partition": 0,
     "offset": 100,
     "broker_id": 2  // Follower's ID
   }

6. Leader updates ISR:
   → ISR for logs/partition-0: {1, 2} (both in-sync)
   → Marks replication successful
```

---

## 🗂️ File System Layout

### Data Directory Structure
```
/data/
├── topics/                        # Message logs
│   ├── events/
│   │   ├── partition_0/
│   │   │   ├── messages.log       # Append-only message log
│   │   │   └── offset_index.json  # Offset → file position mapping
│   │   ├── partition_1/
│   │   │   ├── messages.log
│   │   │   └── offset_index.json
│   │   └── partition_2/
│   │       ├── messages.log
│   │       └── offset_index.json
│   └── logs/
│       ├── partition_0/
│       ├── partition_1/
│       └── partition_2/
└── offsets/                       # Consumer offset tracking
    └── consumer_offsets.json      # {consumer: {topic: {partition: offset}}}
```

### messages.log Format
Newline-delimited JSON (one message per line):

```json
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112000.123,"key":"user1","value":{"action":"login"},"offset":0,"producer_id":"abc123"}
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112001.456,"key":"user2","value":{"action":"logout"},"offset":1,"producer_id":"abc123"}
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112002.789,"key":"user3","value":{"action":"view"},"offset":2,"producer_id":"def456"}
```

### offset_index.json Format
Maps offset to file position for fast seeking:

```json
{
  "0": [0, 178],      // Offset 0 starts at byte 0, size 178 bytes
  "1": [178, 181],    // Offset 1 starts at byte 178, size 181 bytes
  "2": [359, 176]     // Offset 2 starts at byte 359, size 176 bytes
}
```

### consumer_offsets.json Format
Tracks committed offsets per consumer:

```json
{
  "consumer-A": {
    "events": {
      "0": 10,
      "1": 15,
      "2": 8
    },
    "logs": {
      "0": 100,
      "1": 95,
      "2": 103
    }
  },
  "consumer-B": {
    "events": {
      "0": 12,
      "1": 18,
      "2": 9
    }
  }
}
```

---

## 🔧 Configuration Reference

The `config.yaml` file controls all system behavior:

```yaml
# Cluster Configuration
cluster:
  name: yak-cluster              # Cluster identifier
  brokers:
    count: 3                     # Number of brokers in cluster
    replication_factor: 2        # Number of replicas per partition
    base_port: 4200              # Starting port (broker-0 = 4200, broker-1 = 4201, etc.)

# Zookeeper Configuration
zookeeper:
  host: zookeeper                # Hostname (Docker service name)
  port: 6969                     # Zookeeper port
  heartbeat_interval: 2          # Heartbeat frequency (seconds)
  election_timeout: 5            # Leader election timeout (seconds)

# Topic Configuration
topics:
  default_partitions: 3          # Partitions created for new topics
  replication_factor: 2          # Replicas per partition
  retention_hours: 168           # Message retention (7 days)
  auto_create: true              # Auto-create topics on first PRODUCE

# Storage Configuration
storage:
  data_dir: /data/topics         # Message log directory
  offset_dir: /data/offsets      # Consumer offset directory
  flush_interval: 1              # Disk flush interval (seconds)

# Producer Configuration
producer:
  batch_size: 100                # Messages per batch (future feature)
  linger_ms: 10                  # Batch wait time (future feature)
  compression: none              # Compression: none, gzip, snappy (future)
  ack_timeout: 5                 # Acknowledgment timeout (seconds)

# Consumer Configuration
consumer:
  auto_commit: true              # Enable auto-commit
  auto_commit_interval: 5        # Auto-commit frequency (seconds)
  fetch_min_bytes: 1             # Minimum fetch size (future feature)
  fetch_max_wait_ms: 500         # Max fetch wait (future feature)

# Orchestrator Configuration
orchestrator:
  api_host: 0.0.0.0              # API bind address
  api_port: 8000                 # API port
  ui_port: 8080                  # (Reserved) Separate UI port
  container_network: yak_network # Docker network name
  docker_socket: /var/run/docker.sock  # Docker daemon socket

# Logging Configuration
logging:
  level: INFO                    # Log level: DEBUG, INFO, WARNING, ERROR
  format: "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
```

**Configuration Loading:**
- Loaded by `src/common/config.py`
- Accessed via `config.get('key.path', default_value)`
- Environment variables override config file values

---

## 🐳 Docker Architecture

### Container Topology

```
┌─────────────────────────────────────────────────────────────────┐
│                     Docker Host                                  │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │           yak_network (Bridge Network)                    │  │
│  │                                                            │  │
│  │  ┌──────────────┐                                         │  │
│  │  │  zookeeper   │  Port: 6969                             │  │
│  │  │  (Consensus) │  Volume: none                           │  │
│  │  └──────┬───────┘                                         │  │
│  │         │                                                  │  │
│  │    ┌────┴─────┬──────────┬──────────┐                    │  │
│  │    │          │          │          │                     │  │
│  │  ┌─▼─────┐  ┌─▼─────┐  ┌─▼─────┐  ┌─▼───────────────┐  │  │
│  │  │broker-1│  │broker-2│  │broker-3│  │  orchestrator   │  │  │
│  │  │Port:4200│ │Port:4201│ │Port:4202│ │  Port: 8000     │  │  │
│  │  │Vol: b1 │  │Vol: b2 │  │Vol: b3 │  │  Vol: docker.sock│ │  │
│  │  └────────┘  └────────┘  └────────┘  └─────────┬───────┘  │  │
│  │                                                  │          │  │
│  │  ┌───────────────────────────────────────────────┘          │  │
│  │  │  Creates/Manages Ephemeral Containers:                  │  │
│  │  │                                                          │  │
│  │  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐ │  │
│  │  │  │producer-1│  │producer-2│  │consumer-1│  │consumer-2│ │  │
│  │  │  │ --rm     │  │ --rm     │  │ --rm     │  │ --rm     │ │  │
│  │  │  └──────────┘  └──────────┘  └──────────┘  └──────────┘ │  │
│  │  │                                                          │  │
│  └──┴──────────────────────────────────────────────────────────┘  │
│                                                                  │
│  Exposed Ports:                                                 │
│    6969  → zookeeper                                            │
│    4200  → broker-1                                             │
│    4201  → broker-2                                             │
│    4202  → broker-3                                             │
│    8000  → orchestrator (API + UI)                             │
└─────────────────────────────────────────────────────────────────┘
```

### Dockerfile Details

#### `docker/Dockerfile.broker`
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ /app/src/
COPY config.yaml /app/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "src.broker.broker_server"]
```

#### `docker/Dockerfile.orchestrator`
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ /app/src/
COPY config.yaml /app/
# Note: Mounts /var/run/docker.sock for container management
CMD ["uvicorn", "src.orchestrator.api:app", "--host", "0.0.0.0", "--port", "8000"]
```

#### `docker/Dockerfile.producer` & `docker/Dockerfile.consumer`
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ /app/src/
COPY config.yaml /app/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "src.producer.producer_client"]  # or consumer_client
```

### Docker Compose Service Definitions

```yaml
services:
  zookeeper:
    build: {context: ., dockerfile: docker/Dockerfile.zookeeper}
    container_name: yak_zookeeper
    networks: [yak_network]
    ports: ["6969:6969"]
    restart: unless-stopped

  broker-1:
    build: {context: ., dockerfile: docker/Dockerfile.broker}
    container_name: yak_broker_1
    environment:
      - BROKER_ID=0
      - ZOOKEEPER_HOST=zookeeper
    depends_on: [zookeeper]
    networks: [yak_network]
    ports: ["4200:4200"]
    volumes: [broker1_data:/data]
    restart: unless-stopped

  # broker-2, broker-3: Similar configuration with BROKER_ID=1,2

  orchestrator:
    build: {context: ., dockerfile: docker/Dockerfile.orchestrator}
    container_name: yak_orchestrator
    ports: ["8000:8000"]
    volumes: [/var/run/docker.sock:/var/run/docker.sock]  # KEY: Docker control
    networks: [yak_network]
    depends_on: [broker-1, broker-2, broker-3]
    restart: unless-stopped

networks:
  yak_network:
    driver: bridge
    name: yak_network

volumes:
  broker1_data: {name: yak_broker1_data}
  broker2_data: {name: yak_broker2_data}
  broker3_data: {name: yak_broker3_data}
```

---

## 🎮 Usage Examples

### Example 1: Interactive Producer

```bash
# Start interactive producer
yak producer events

# Or via Docker directly
docker run --rm -it --network yak_network \
  -e TOPIC=events -e BROKER_HOST=broker-1 \
  yak_producer:latest

# Interactive prompt appears:
=== Producer for topic 'events' ===
Enter messages (JSON format or plain text)
Type 'quit' or 'exit' to stop

Enter message: {"user_id": "user123", "action": "login", "timestamp": "2024-01-24T10:00:00Z"}
Enter key (optional, press Enter to skip): user123

# Message sent to events/partition-1 at offset 42
```

### Example 2: Batch Producer from File

```bash
# Create messages.jsonl with newline-delimited JSON
cat > messages.jsonl << EOF
{"value": {"event": "login", "user": "alice"}, "key": "alice"}
{"value": {"event": "logout", "user": "bob"}, "key": "bob"}
{"value": {"event": "purchase", "user": "charlie", "amount": 99.99}, "key": "charlie"}
EOF

# Send batch
python -m src.producer.producer_client events --file messages.jsonl
# Line 1: Sent
# Line 2: Sent
# Line 3: Sent
```

### Example 3: Consumer from Beginning

```bash
# Consume all messages from start
yak consumer events --from-beginning

# Or with custom consumer ID
yak consumer events --from-beginning --consumer-id analytics-worker

# Output:
=== Consumer for topic 'events' ===
Consumer ID: analytics-worker
From beginning: True
Waiting for messages... (Press Ctrl+C to stop)

[events/0@5]
{
  "user_id": "user123",
  "action": "login"
}

[events/1@42]
{
  "user_id": "user456",
  "action": "purchase",
  "amount": 99.99
}
```

### Example 4: Programmatic Producer (Python)

```python
import asyncio
from src.producer.producer_client import ProducerClient

async def main():
    producer = ProducerClient(topic="metrics", broker_host="localhost")
    await producer.connect()
    
    # Send messages
    for i in range(100):
        await producer.send(
            value={
                "metric": "cpu_usage",
                "value": 75.5 + i * 0.1,
                "host": f"server-{i % 10}"
            },
            key=f"server-{i % 10}"  # Same key → same partition
        )
    
    await producer.close()

asyncio.run(main())
```

### Example 5: Programmatic Consumer (Python)

```python
import asyncio
from src.consumer.consumer_client import ConsumerClient

def process_message(message):
    """Callback function to process each message"""
    print(f"Processing: {message.value}")
    # Your business logic here
    # e.g., update database, send email, etc.

async def main():
    consumer = ConsumerClient(
        topic="metrics",
        consumer_id="metrics-processor",
        broker_host="localhost",
        auto_commit=True,
        auto_commit_interval=10
    )
    
    await consumer.connect()
    await consumer.subscribe(from_beginning=False)
    
    # Start consuming (blocks until Ctrl+C)
    await consumer.consume(process_message)
    
    await consumer.close()

asyncio.run(main())
```

### Example 6: REST API Usage

```bash
# Create producer via API
curl -X POST http://localhost:8000/api/producer/create \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "analytics",
    "interactive": false,
    "broker_host": "broker-1"
  }'

# Response:
{
  "success": true,
  "container_id": "a1b2c3d4",
  "full_id": "a1b2c3d4e5f6g7h8...",
  "topic": "analytics",
  "type": "producer"
}

# List all containers
curl http://localhost:8000/api/containers | jq

# Response:
{
  "success": true,
  "containers": [
    {
      "container_id": "a1b2c3d4",
      "type": "producer",
      "topic": "analytics",
      "status": "running",
      "created_at": "2024-01-24T10:00:00"
    }
  ],
  "count": 1
}

# Get cluster stats
curl http://localhost:8000/api/stats | jq

# Response:
{
  "success": true,
  "stats": {
    "total_containers": 5,
    "producers": 2,
    "consumers": 3,
    "topics": 2
  }
}

# Stop container
curl -X POST http://localhost:8000/api/container/stop \
  -H "Content-Type: application/json" \
  -d '{"container_id": "a1b2c3d4"}'
```

### Example 7: WebSocket Real-time Updates

```javascript
// Connect to WebSocket
const ws = new WebSocket('ws://localhost:8000/ws');

ws.onopen = () => {
  console.log('Connected to YAK orchestrator');
};

ws.onmessage = (event) => {
  const data = JSON.parse(event.data);
  
  switch (data.type) {
    case 'initial_data':
      console.log('Initial containers:', data.containers);
      break;
    
    case 'container_created':
      console.log('New container:', data.container);
      // Update UI to show new container
      break;
    
    case 'container_stopped':
      console.log('Container stopped:', data.container_id);
      // Remove from UI
      break;
    
    case 'status_update':
      console.log('Status update:', data.stats);
      // Update dashboard metrics
      break;
  }
};

ws.onerror = (error) => {
  console.error('WebSocket error:', error);
};

ws.onclose = () => {
  console.log('Disconnected from YAK orchestrator');
};
```

---

## 🧪 Testing (Future Implementation)

While the `tests/` directory exists, comprehensive tests are not yet implemented. Here's the recommended testing strategy:

### Unit Tests (Planned)

```python
# tests/test_partition_manager.py
import pytest
from src.broker.partition_manager import PartitionManager

def test_partition_assignment():
    pm = PartitionManager(broker_id=0, num_brokers=3, replication_factor=2)
    pm.create_topic("test", 3, "/tmp/test_data")
    
    assert pm.get_topic_partitions("test") == 3
    assert pm.get_leader("test", 0) == 0  # Round-robin: partition 0 → broker 0
    assert pm.get_leader("test", 1) == 1  # partition 1 → broker 1
    assert pm.get_leader("test", 2) == 2  # partition 2 → broker 2

def test_key_based_routing():
    pm = PartitionManager(broker_id=0, num_brokers=3, replication_factor=2)
    pm.create_topic("test", 3, "/tmp/test_data")
    
    # Same key should always go to same partition
    partition1 = pm.get_partition_for_key("test", "user123")
    partition2 = pm.get_partition_for_key("test", "user123")
    assert partition1 == partition2
```

```python
# tests/test_storage.py
import pytest
from src.broker.storage import PartitionStorage

@pytest.mark.asyncio
async def test_append_and_read():
    storage = PartitionStorage("test", 0, "/tmp/test_data")
    
    # Append message
    offset = await storage.append('{"msg": "test"}')
    assert offset == 0
    
    # Read back
    message = await storage.read(0)
    assert message == '{"msg": "test"}'

@pytest.mark.asyncio
async def test_offset_index():
    storage = PartitionStorage("test", 0, "/tmp/test_data")
    
    # Append multiple messages
    await storage.append('{"msg": "first"}')
    await storage.append('{"msg": "second"}')
    await storage.append('{"msg": "third"}')
    
    # Verify offsets
    assert await storage.get_latest_offset() == 3
    assert await storage.get_earliest_offset() == 0
```

### Integration Tests (Planned)

```python
# tests/test_integration.py
import pytest
import asyncio
from src.producer.producer_client import ProducerClient
from src.consumer.consumer_client import ConsumerClient

@pytest.mark.asyncio
async def test_producer_consumer_flow():
    """Test end-to-end message flow"""
    
    # Start consumer
    received_messages = []
    
    def callback(message):
        received_messages.append(message.value)
    
    consumer = ConsumerClient("test-topic", broker_host="localhost")
    await consumer.connect()
    await consumer.subscribe(from_beginning=True)
    
    # Start consumer in background
    consumer_task = asyncio.create_task(consumer.consume(callback))
    
    # Send messages
    producer = ProducerClient("test-topic", broker_host="localhost")
    await producer.connect()
    
    await producer.send({"msg": "hello"})
    await producer.send({"msg": "world"})
    
    # Wait for messages to be received
    await asyncio.sleep(2)
    
    # Verify
    assert len(received_messages) == 2
    assert received_messages[0]["msg"] == "hello"
    assert received_messages[1]["msg"] == "world"
    
    # Cleanup
    consumer_task.cancel()
    await producer.close()
    await consumer.close()
```

**To run tests (once implemented):**
```bash
pip install pytest pytest-asyncio
pytest tests/ -v
```

---

## 🔍 Monitoring & Debugging

### View Broker Logs

```bash
# All services
make logs

# Specific service
docker logs yak_broker_1 -f
docker logs yak_orchestrator -f

# With timestamps
docker logs yak_broker_1 --timestamps
```

### Inspect Data Files

```bash
# Access broker container
docker exec -it yak_broker_1 /bin/bash

# Inside container:
cd /data/topics/my-topic/partition_0
cat messages.log | jq       # View messages as pretty JSON
cat offset_index.json | jq  # View offset index

cd /data/offsets
cat consumer_offsets.json | jq  # View committed offsets
```

### Check Container Status

```bash
# Via CLI
yak ps

# Via API
curl http://localhost:8000/api/containers | jq

# Via Docker
docker ps --filter network=yak_network
```

### Monitor Metrics

```bash
# Cluster stats
yak stats

# Topic stats
yak topics

# Container logs
yak logs <container_id>
```

### Debug Connection Issues

```bash
# Test broker connectivity
telnet localhost 4200
# Or
nc -zv localhost 4200

# Check Docker network
docker network inspect yak_network

# Check if services can resolve each other
docker exec yak_broker_1 ping zookeeper
docker exec yak_orchestrator ping broker-1
```

### Performance Profiling (Python)

```bash
# Profile broker startup
python -m cProfile -o broker.prof -m src.broker.broker_server

# Analyze profile
python -m pstats broker.prof
# In pstats prompt:
# sort cumtime
# stats 20
```

---

## ⚠️ Known Limitations & Future Work

### Current Limitations

1. **No Consumer Groups**: Single-consumer groups only (multi-consumer rebalancing not implemented)
2. **No Compression**: Message compression not yet supported
3. **No Authentication**: No security/auth layer (anyone can connect)
4. **No TLS/SSL**: All communication is plaintext
5. **No Schema Registry**: No schema validation for messages
6. **No Transactions**: No transactional message sends
7. **Basic Error Handling**: Some edge cases may not be gracefully handled
8. **No Metrics Export**: Prometheus/Grafana integration not implemented
9. **No Admin API**: No REST endpoints for topic/partition management

### Type Safety Issues (Minor)

Some LSP type warnings exist (non-blocking):
- Optional type handling in `config.py`
- Writer attribute checks in producers/consumers
- Partition/offset checks in replication logic

**Fix pattern:**
```python
# Before (warning)
self.writer.write(data)

# After (type-safe)
if self.writer is not None:
    self.writer.write(data)
else:
    raise RuntimeError("Not connected")
```

### Testing Gaps

- ❌ No unit tests yet
- ❌ No integration tests
- ❌ No performance benchmarks
- ❌ No chaos engineering tests (failure scenarios)

### Future Enhancements

#### High Priority
- [ ] **Consumer Groups**: Multi-consumer rebalancing with partition assignment
- [ ] **Test Suite**: Comprehensive unit and integration tests
- [ ] **Health Checks**: `/health` and `/ready` endpoints
- [ ] **Graceful Shutdown**: SIGTERM handling for clean shutdowns
- [ ] **Structured Logging**: JSON logs with correlation IDs

#### Medium Priority
- [ ] **Metrics Export**: Prometheus metrics endpoint
- [ ] **Admin API**: REST API for topic/partition management
- [ ] **Message Compression**: gzip, snappy, lz4 support
- [ ] **Schema Registry**: Avro/Protobuf schema validation
- [ ] **Performance Tuning**: Message batching, connection pooling

#### Low Priority
- [ ] **Authentication**: SASL/SCRAM, OAuth2
- [ ] **TLS/SSL**: Encrypted communication
- [ ] **Transactions**: Exactly-once semantics
- [ ] **Kubernetes**: Helm charts and StatefulSets
- [ ] **Multi-datacenter**: Cross-region replication

---

## 📚 Architecture Decisions

### Why Asyncio?

**Decision**: Use Python's `asyncio` for all I/O operations

**Rationale**:
- Single-threaded concurrency (no GIL issues)
- High connection capacity (1000s of concurrent clients)
- Native async/await syntax (clean code)
- Ecosystem support (aiofiles, asyncio streams)

**Trade-offs**:
- Steeper learning curve than threads
- Debugging async code is harder
- Must use async-compatible libraries

### Why JSON over Binary Protocols?

**Decision**: Use JSON for message serialization

**Rationale**:
- Human-readable for debugging
- Language-agnostic (easy to integrate with other systems)
- Pydantic provides type safety and validation
- Flexible schema evolution

**Trade-offs**:
- Larger message size than binary formats (Protobuf, Avro)
- Slower serialization than binary
- No built-in schema registry

### Why Docker Compose over Kubernetes?

**Decision**: Use Docker Compose for orchestration

**Rationale**:
- Simpler local development
- Easier to understand for learning purposes
- No need for cluster management complexity
- Faster iteration during development

**Trade-offs**:
- Not production-ready for large scale
- No auto-scaling or self-healing
- Single-host limitation

### Why Ephemeral Containers for Clients?

**Decision**: Use `--rm` flag for producer/consumer containers

**Rationale**:
- Auto-cleanup (no orphaned containers)
- Cleaner resource management
- Encourages stateless client design
- Matches microservices patterns

**Trade-offs**:
- Logs lost on exit (unless externalized)
- Can't inspect stopped containers
- Restart requires recreation

### Why 3 Brokers?

**Decision**: Default to 3-broker cluster

**Rationale**:
- Minimum for high availability (can lose 1 broker)
- Balanced resource usage
- Realistic multi-node setup
- Demonstrates distributed concepts

**Trade-offs**:
- Higher resource usage than single broker
- More complex networking
- Replication overhead

---

## 🎓 Learning Path

If you're using this project to learn distributed systems, here's a recommended path:

### Level 1: Basic Usage
1. Start the cluster (`make up`)
2. Create a producer and send messages
3. Create a consumer and receive messages
4. Explore the web dashboard
5. Use the CLI tool

### Level 2: Understanding Components
1. Read `src/common/message.py` - understand the message format
2. Read `src/producer/producer_client.py` - see how messages are sent
3. Read `src/consumer/consumer_client.py` - see how consumers work
4. Inspect storage files in Docker volumes

### Level 3: Distributed Concepts
1. Read `src/broker/partition_manager.py` - learn partition assignment
2. Read `src/broker/replication.py` - understand replication protocol
3. Test failover: Stop broker-1, observe replica promotion
4. Read `src/broker/storage.py` - understand offset management

### Level 4: Advanced Topics
1. Read `src/orchestrator/` - container orchestration patterns
2. Modify configuration, observe behavior changes
3. Implement a new message type
4. Add metrics collection
5. Write integration tests

### Level 5: Production Readiness
1. Add authentication layer
2. Implement TLS/SSL
3. Add Prometheus metrics
4. Create Kubernetes manifests
5. Implement consumer groups
6. Add schema registry

---

## 🤝 Contributing

Contributions are welcome! Here's how to get started:

### Setting Up Development Environment

```bash
# Clone repository
git clone <repository-url>
cd YetAnotherKafka

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
pip install -e ".[dev]"  # Install in editable mode with dev dependencies

# Install pre-commit hooks (if configured)
pre-commit install
```

### Code Style

- **Formatter**: Black (configured at 88 chars/line)
- **Type Hints**: Use type hints for all functions
- **Docstrings**: Google-style docstrings for classes and public methods
- **Imports**: Group by stdlib, third-party, local

```bash
# Format code
black src/

# Type check (if mypy is configured)
mypy src/
```

### Adding Features

1. Create a feature branch: `git checkout -b feature/my-feature`
2. Implement the feature
3. Write tests
4. Update documentation (README, code comments)
5. Submit pull request

### Testing Your Changes

```bash
# Run tests
pytest tests/ -v

# Run specific test
pytest tests/test_broker.py::test_partition_assignment -v

# Run with coverage
pytest --cov=src tests/
```

---


### REST API Endpoints

| Endpoint | Method | Request Body | Response | Description |
|----------|--------|--------------|----------|-------------|
| `/` | GET | - | HTML | Dashboard UI |
| `/api/health` | GET | - | `{"status": "healthy"}` | Health check |
| `/api/producer/create` | POST | `CreateProducerRequest` | `ProducerResponse` | Create producer container |
| `/api/consumer/create` | POST | `CreateConsumerRequest` | `ConsumerResponse` | Create consumer container |
| `/api/containers` | GET | - | `ContainersResponse` | List all active containers |
| `/api/topics` | GET | - | `TopicsResponse` | List all topics with stats |
| `/api/container/stop` | POST | `StopContainerRequest` | `StopResponse` | Stop a container |
| `/api/container/{id}/logs` | GET | Query: `tail` (int) | `LogsResponse` | Get container logs |
| `/api/stats` | GET | - | `StatsResponse` | Cluster statistics |
| `/ws` | WebSocket | - | JSON messages | Real-time updates |

#### Request/Response Schemas

**CreateProducerRequest:**
```json
{
  "topic": "string",           // Required: Topic name
  "interactive": true,          // Optional: Enable interactive mode (default: true)
  "broker_host": "broker-1"     // Optional: Broker to connect to (default: "broker-1")
}
```

**CreateConsumerRequest:**
```json
{
  "topic": "string",            // Required: Topic name
  "consumer_id": "string",      // Optional: Consumer ID (auto-generated if not provided)
  "from_beginning": false,      // Optional: Start from offset 0 (default: false)
  "broker_host": "broker-1"     // Optional: Broker to connect to (default: "broker-1")
}
```

**StopContainerRequest:**
```json
{
  "container_id": "string"      // Required: Full or short container ID
}
```

**ProducerResponse:**
```json
{
  "success": true,
  "container_id": "a1b2c3d4",   // Short container ID
  "full_id": "a1b2c3d4...",     // Full container ID
  "topic": "my-topic",
  "type": "producer"
}
```

**ConsumerResponse:**
```json
{
  "success": true,
  "container_id": "e5f6g7h8",
  "full_id": "e5f6g7h8...",
  "topic": "my-topic",
  "consumer_id": "consumer-A",
  "type": "consumer"
}
```

**ContainersResponse:**
```json
{
  "success": true,
  "containers": [
    {
      "container_id": "a1b2c3d4",
      "full_id": "a1b2c3d4e5f6g7h8...",
      "type": "producer",
      "topic": "my-topic",
      "consumer_id": null,
      "status": "running",
      "created_at": "2024-01-24T10:00:00"
    }
  ],
  "count": 1
}
```

**TopicsResponse:**
```json
{
  "success": true,
  "topics": [
    {
      "name": "my-topic",
      "producers": 2,
      "consumers": 3
    }
  ],
  "count": 1
}
```

**StatsResponse:**
```json
{
  "success": true,
  "stats": {
    "total_containers": 5,
    "producers": 2,
    "consumers": 3,
    "topics": 2
  }
}
```

**LogsResponse:**
```json
{
  "success": true,
  "container_id": "a1b2c3d4",
  "logs": "2024-01-24 10:00:00 - INFO - Producer started\n..."
}
```

#### WebSocket Messages

**Initial Data (on connection):**
```json
{
  "type": "initial_data",
  "containers": [...]            // Array of container objects
}
```

**Container Created:**
```json
{
  "type": "container_created",
  "container": {
    "id": "a1b2c3d4",
    "type": "producer",
    "topic": "my-topic"
  }
}
```

**Container Stopped:**
```json
{
  "type": "container_stopped",
  "container_id": "a1b2c3d4"
}
```

**Status Update (every 5 seconds):**
```json
{
  "type": "status_update",
  "containers": [...],           // Current containers
  "stats": {                     // Current stats
    "total_containers": 5,
    "producers": 2,
    "consumers": 3,
    "topics": 2
  }
}
```

---

## 📖 Comparison: v1.0 vs v2.0

### Code Metrics

| Metric | v1.0 (2022) | v2.0 (2026) | Change |
|--------|-------------|-------------|--------|
| Lines of Code | ~200 | ~3,000 | **15x increase** |
| Files | 4 | 20 | **5x increase** |
| Dependencies | 0 | 15 | **New** |
| Dockerfiles | 0 | 5 | **New** |

### Feature Comparison

| Feature | v1.0 (2022) | v2.0 (2026) |
|---------|-------------|-------------|
| **I/O Model** | Blocking sockets | Async (asyncio) |
| **Message Format** | Tab-delimited text | JSON (Pydantic) |
| **Brokers** | 1 broker | 3-broker cluster |
| **Partitioning** | ❌ None | ✅ 3 partitions/topic |
| **Replication** | ❌ None | ✅ 2-factor replication |
| **Offset Management** | ❌ None | ✅ Persistent offsets |
| **Containerization** | ❌ None | ✅ Full Docker Compose |
| **Dynamic Containers** | ❌ None | ✅ Ephemeral containers |
| **Web Dashboard** | ❌ None | ✅ Real-time WebSocket UI |
| **REST API** | ❌ None | ✅ 9 endpoints |
| **CLI Tool** | ❌ None | ✅ Rich CLI |
| **Consumer Groups** | ❌ None | ⚠️ Foundation only |
| **Message Compression** | ❌ None | ❌ Not yet |
| **Authentication** | ❌ None | ❌ Not yet |

### Architecture Evolution

**v1.0 (2022):**
```
Producer → Socket → Broker → Socket → Consumer
    ↓                ↓
Plain text    In-memory storage
```

**v2.0 (2026):**
```
Producer → JSON/TCP → Broker Cluster ← Zookeeper
                     ↓           ↓
                Partition    Replication
                     ↓           ↓
                 Storage ← Offset Manager
                     ↓
               Consumer ← Auto-commit
                     ↑
              Orchestrator (REST API, UI, CLI)
```

---

## 🎯 Project Roadmap

### ✅ Completed (v2.0)
- [x] Complete async rewrite with asyncio
- [x] JSON serialization with Pydantic
- [x] 3-broker cluster architecture
- [x] Partitioning with hash-based routing
- [x] Leader-follower replication
- [x] ISR tracking and failover
- [x] Persistent offset management
- [x] Auto-commit and manual commit
- [x] Docker Compose orchestration
- [x] Ephemeral container management
- [x] REST API with FastAPI
- [x] Web dashboard with WebSocket
- [x] CLI tool with Click + Rich
- [x] Comprehensive documentation

### 🚧 In Progress
- [ ] Unit test suite
- [ ] Integration tests
- [ ] Type safety improvements

### 📋 Planned (v2.1)
- [ ] Consumer groups with rebalancing
- [ ] Health check endpoints
- [ ] Graceful shutdown (SIGTERM handling)
- [ ] Structured JSON logging
- [ ] Prometheus metrics export
- [ ] Admin API (create/delete topics)

### 🔮 Future (v3.0+)
- [ ] Message compression (gzip, snappy, lz4)
- [ ] Schema registry (Avro, Protobuf)
- [ ] TLS/SSL encryption
- [ ] Authentication (SASL, OAuth2)
- [ ] Authorization (ACLs)
- [ ] Transactions (exactly-once semantics)
- [ ] Kubernetes deployment (Helm charts)
- [ ] Multi-datacenter replication
- [ ] Stream processing API

---

## 🛠️ Troubleshooting

### Common Issues

#### Issue: "Cannot connect to broker"

**Symptoms:**
```
ERROR - Failed to connect to broker: [Errno 61] Connection refused
```

**Solutions:**
1. Check if brokers are running:
   ```bash
   docker ps | grep broker
   ```
2. Check if correct host/port:
   ```bash
   # Inside Docker network
   broker_host = "broker-1"  # Correct
   broker_host = "localhost"  # Wrong (use this only outside Docker)
   ```
3. Check broker logs:
   ```bash
   docker logs yak_broker_1
   ```

#### Issue: "Container creation fails"

**Symptoms:**
```
Error: No such image: yak_producer:latest
```

**Solutions:**
1. Build client images:
   ```bash
   make build-clients
   ```
2. Verify images exist:
   ```bash
   docker images | grep yak
   ```

#### Issue: "Offset not committing"

**Symptoms:**
- Consumer restarts from beginning every time

**Solutions:**
1. Check auto-commit is enabled:
   ```python
   consumer = ConsumerClient(topic, auto_commit=True)
   ```
2. Check offset files:
   ```bash
   docker exec yak_broker_1 cat /data/offsets/consumer_offsets.json
   ```
3. Ensure graceful shutdown (Ctrl+C, not kill -9)

#### Issue: "Messages not replicating"

**Symptoms:**
- Only leader has data, replicas don't

**Solutions:**
1. Check broker connectivity:
   ```bash
   docker exec yak_broker_1 ping broker-2
   ```
2. Check replication logs:
   ```bash
   docker logs yak_broker_1 | grep -i replication
   ```
3. Verify replication factor in config:
   ```yaml
   cluster:
     brokers:
       replication_factor: 2  # Should be < broker count
   ```

#### Issue: "Dashboard not loading"

**Symptoms:**
- http://localhost:8000 not accessible

**Solutions:**
1. Check orchestrator is running:
   ```bash
   docker ps | grep orchestrator
   ```
2. Check orchestrator logs:
   ```bash
   docker logs yak_orchestrator
   ```
3. Verify port mapping:
   ```bash
   docker port yak_orchestrator
   # Should show: 8000/tcp -> 0.0.0.0:8000
   ```

### Getting Help

- **Documentation**: Read this README and `QUICKSTART.md`
- **Logs**: Always check `docker logs` for errors
- **GitHub Issues**: Report bugs with logs and steps to reproduce
- **Code Comments**: Most modules have detailed docstrings

---

## 🎓 Learning Resources

### Distributed Systems Concepts
- [Designing Data-Intensive Applications](https://dataintensive.net/) by Martin Kleppmann
- [Patterns of Distributed Systems](https://martinfowler.com/articles/patterns-of-distributed-systems/) by Martin Fowler
- [Distributed Systems for Fun and Profit](http://book.mixu.net/distsys/)

### Apache Kafka
- [Official Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [Understanding Kafka Replication](https://www.confluent.io/blog/hands-free-kafka-replication-a-lesson-in-operational-simplicity/)

### Python Async Programming
- [Python AsyncIO Documentation](https://docs.python.org/3/library/asyncio.html)
- [AsyncIO Tutorial](https://realpython.com/async-io-python/)
- [Understanding Async/Await](https://snarky.ca/how-the-heck-does-async-await-work-in-python/)

### Docker & Containers
- [Docker Official Documentation](https://docs.docker.com/)
- [Docker Compose Tutorial](https://docs.docker.com/compose/gettingstarted/)
- [Docker SDK for Python](https://docker-py.readthedocs.io/)

### FastAPI & Web Development
- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [WebSockets with FastAPI](https://fastapi.tiangolo.com/advanced/websockets/)
- [Pydantic Documentation](https://docs.pydantic.dev/)

---

## 📜 License

MIT License

Copyright (c) 2024 YetAnotherKafka Contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

---

## 👥 Contributors

### Original Project (2022)
- PES University UE20CS322 Big Data Project Team

### v2.0 Modernization (2024-2026)
- **Lead Developer**: [Your Name]
- **Original Concept**: PES University Big Data Course

### Contributing
We welcome contributions! See the **Contributing** section above for details on:
- Setting up development environment
- Code style guidelines
- Testing requirements
- Pull request process

---

## 📞 Contact & Support

- **Issues**: [GitHub Issues](https://github.com/yourusername/YetAnotherKafka/issues)
- **Discussions**: [GitHub Discussions](https://github.com/yourusername/YetAnotherKafka/discussions)
- **Email**: your.email@example.com

---

## 🙏 Acknowledgments

- **Apache Kafka**: For the original design patterns and concepts
- **PES University**: For the original project foundation
- **Python AsyncIO Community**: For excellent async libraries
- **FastAPI**: For the modern web framework
- **Docker**: For containerization technology

---

## 📚 Related Projects

- [Apache Kafka](https://kafka.apache.org/) - The original distributed streaming platform
- [Redpanda](https://redpanda.com/) - Kafka-compatible streaming platform in C++
- [Pulsar](https://pulsar.apache.org/) - Distributed messaging and streaming
- [NATS](https://nats.io/) - Cloud-native messaging system
- [RabbitMQ](https://www.rabbitmq.com/) - Message broker with multiple protocols

---

## 🎉 Project Status

**YetAnotherKafka v2.0 is COMPLETE and FUNCTIONAL!**

✅ All core features implemented  
✅ 3,000+ lines of production-quality code  
✅ Full async rewrite from original  
✅ Docker-based deployment  
✅ Web UI, CLI, and REST API  
✅ Comprehensive documentation  

⚠️ Not yet production-ready for large scale (no auth, no TLS, minimal tests)  
⚠️ Best suited for learning, development, and small-scale use cases  

**Next Steps**: Add testing, improve type safety, implement consumer groups

---

**Happy Streaming! 🚀**

*Build your own distributed systems. Learn by doing. Understand through implementation.*

---

**Project Statistics:**
- **Lines of Code**: 3,000+
- **Modules**: 20
- **Commits**: [Your commit count]
- **Stars**: [GitHub stars]
- **Version**: 2.0.0
- **Status**: Active Development

**Last Updated**: January 2026
