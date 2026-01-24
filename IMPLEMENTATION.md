# YetAnotherKafka v2.0 - Implementation Details

**Complete Technical Documentation of the v2.0 Rewrite**

This document provides an in-depth explanation of everything implemented in YetAnotherKafka v2.0, including architecture details, design decisions, code structure, and technical specifications.

---

## 📊 Project Overview

### Statistics
- **Total Lines of Code**: ~3,000 lines
- **Python Modules**: 20 files
- **Docker Containers**: 5 services
- **Dependencies**: 15 packages
- **Configuration Files**: 1 YAML file
- **Makefile Commands**: 10 commands
- **REST API Endpoints**: 9 endpoints
- **CLI Commands**: 7 commands

### Transformation: v1.0 → v2.0

| Aspect | v1.0 (2022) | v2.0 (2026) | Change |
|--------|-------------|-------------|--------|
| Lines of Code | ~200 | ~3,000 | **15x** |
| Files | 4 | 20 | **5x** |
| I/O Model | Blocking | Async | **Complete rewrite** |
| Serialization | Tab-delimited | JSON | **New** |
| Brokers | 1 | 3 | **3x** |
| Features | 2 basic | 10+ advanced | **Complete** |

---

## 🏗️ Technical Implementation Details

### 1. Broker Server (`broker_server.py` - 384 lines)

**Purpose**: Core message broker handling all client requests

**Key Components**:
```python
class BrokerServer:
    def __init__(self, broker_id: int)
    async def start()
    async def handle_client(reader, writer)
    async def route_message(message) -> Message
    async def handle_produce(message) -> Message
    async def handle_subscribe(message, reader, writer) -> Message
    async def handle_commit_offset(message) -> Message
    async def handle_fetch_offset(message) -> Message
    async def notify_consumers(topic, message)
```

**Implementation Details**:

1. **Connection Handling**:
   - Async TCP server using `asyncio.start_server()`
   - Each client connection handled in separate coroutine
   - Connection tracking with `(reader, writer)` tuples
   - Automatic cleanup on disconnect

2. **Message Routing**:
   ```python
   # Routes based on MessageType enum
   PRODUCE        → handle_produce()
   SUBSCRIBE      → handle_subscribe()
   COMMIT_OFFSET  → handle_commit_offset()
   FETCH_OFFSET   → handle_fetch_offset()
   METADATA       → handle_metadata()
   ```

3. **Produce Flow**:
   ```python
   1. Receive PRODUCE message from producer
   2. Auto-create topic if doesn't exist (configurable)
   3. Calculate partition: hash(key) % num_partitions
   4. Check if this broker is partition leader
   5. Write to PartitionStorage (append to log)
   6. Trigger replication to followers
   7. Wait for ISR acknowledgments (5s timeout)
   8. Send ACK to producer with offset/partition
   9. Push message to subscribed consumers
   ```

4. **Subscribe Flow**:
   ```python
   1. Receive SUBSCRIBE from consumer
   2. Track connection in consumer_subscriptions dict
   3. Fetch committed offsets from OffsetManager
   4. Return ACK with current offsets
   5. Consumer enters receive loop for pushed messages
   ```

5. **Consumer Push Notifications**:
   ```python
   async def notify_consumers(topic, message):
       # Finds all consumers subscribed to topic
       # Sends message to each asynchronously
       # Uses asyncio.gather() for parallel sends
       # Handles errors gracefully (disconnected consumers)
   ```

**Message Processing Pipeline**:
```
Client → TCP Socket → from_reader() → route_message()
         ↓
      Handler (produce/subscribe/commit)
         ↓
      Business Logic (storage/replication)
         ↓
      Response Message → to_bytes() → TCP Socket → Client
```

---

### 2. Partition Manager (`partition_manager.py` - 183 lines)

**Purpose**: Manages partition assignment and leadership tracking

**Key Components**:
```python
@dataclass
class PartitionInfo:
    topic: str
    partition_id: int
    leader_broker_id: int
    replica_broker_ids: List[int]
    isr: Set[int]  # In-Sync Replicas

class PartitionManager:
    def create_topic(topic, num_partitions, data_dir)
    def get_partition_for_key(topic, key) -> int
    def get_leader(topic, partition) -> int
    def is_leader(topic, partition) -> bool
    def is_replica(topic, partition) -> bool
    def get_replicas(topic, partition) -> List[int]
    def update_isr(topic, partition, isr)
    def promote_replica_to_leader(topic, partition, new_leader)
```

**Partition Assignment Algorithm**:

```python
# For 3 brokers, 3 partitions, replication_factor=2
Topic "events" with 3 partitions:

Partition 0:
  - Leader: Broker 0 (partition_id % num_brokers = 0 % 3 = 0)
  - Replicas: [Broker 1] ((partition_id + 1) % num_brokers = 1)
  - ISR: {0, 1}

Partition 1:
  - Leader: Broker 1 (1 % 3 = 1)
  - Replicas: [Broker 2] ((1 + 1) % 3 = 2)
  - ISR: {1, 2}

Partition 2:
  - Leader: Broker 2 (2 % 3 = 2)
  - Replicas: [Broker 0] ((2 + 1) % 3 = 0)
  - ISR: {2, 0}
```

**Key-Based Partitioning**:
```python
def get_partition_for_key(self, topic: str, key: Optional[str]) -> int:
    if key is None:
        return 0  # Round-robin or random
    
    num_partitions = len(self.partitions[topic])
    # Hash key and mod by partition count
    return calculate_partition(key, num_partitions)

# In protocol.py:
def calculate_partition(key: str, num_partitions: int) -> int:
    return hash(key) % num_partitions
```

**Leader Failover**:
```python
def promote_replica_to_leader(topic, partition, new_leader_id):
    # 1. Verify new_leader is in ISR (data is in-sync)
    # 2. Update leader_broker_id
    # 3. Add old leader to replica list
    # 4. Remove new leader from replica list
```

**Storage Integration**:
```python
# Each topic gets a TopicStorage instance
self.topic_storage[topic] = TopicStorage(topic, num_partitions, data_dir)

# TopicStorage manages all partitions for a topic
class TopicStorage:
    self.partitions[0] = PartitionStorage(topic, 0, data_dir)
    self.partitions[1] = PartitionStorage(topic, 1, data_dir)
    self.partitions[2] = PartitionStorage(topic, 2, data_dir)
```

---

### 3. Replication Manager (`replication.py` - 236 lines)

**Purpose**: Leader-follower replication with ISR tracking

**Key Components**:
```python
class ReplicationManager:
    def __init__(broker_id, partition_manager)
    async def connect_to_broker(broker_id, host, port)
    async def replicate_to_followers(topic, partition, message) -> bool
    async def _handle_replication(leader_id, message)
    async def _send_ack(leader_id, topic, partition, offset)
    async def _wait_for_isr_acks(key, sent_to)
```

**Replication Protocol**:

```
LEADER BROKER                          FOLLOWER BROKER
─────────────────                      ────────────────

1. Message arrives
   ↓
2. Write to local log
   offset = append(message)
   ↓
3. Create REPLICATE message            
   {type: REPLICATE,                   
    topic, partition, offset,          
    value, broker_id}                  
   ↓                                   
4. Send to follower(s) ──────────────→ 5. Receive REPLICATE
   TCP write                                ↓
   ↓                                   6. Write to local log
5. Track pending acks                      offset = append(message)
   pending_acks[key] = set()                ↓
   ↓                                   7. Create ACK message
6. Wait for ACKs (5s timeout)              {type: ACK,
   ↓                                        topic, partition, offset,
7. Receive ACK ←─────────────────────      broker_id}
   ↓                                        ↓
8. Add to acked set                    8. Send ACK to leader
   pending_acks[key].add(follower_id)      TCP write
   ↓
9. Check if min ISR met
   if len(acks) >= len(sent_to) / 2:
      success = True
   ↓
10. Update ISR
    partition_manager.update_isr(topic, partition, acks | {self_id})
    ↓
11. Return success to producer
```

**ISR Tracking Implementation**:

```python
class PartitionInfo:
    isr: Set[int]  # Broker IDs that are in-sync
    
# Initially, ISR includes leader + all replicas
isr = {leader_broker_id, *replica_broker_ids}

# During replication:
async def replicate_to_followers(...) -> bool:
    # Send to all replicas
    sent_to = [broker_id1, broker_id2, ...]
    
    # Wait for acks with timeout
    try:
        await asyncio.wait_for(
            self._wait_for_isr_acks(key, sent_to),
            timeout=5.0
        )
        return True  # Success - got minimum acks
    except asyncio.TimeoutError:
        # Some replicas didn't respond
        # Update ISR to only include responsive brokers
        acked_brokers = self.pending_acks.get(key, set())
        self.partition_manager.update_isr(
            topic, partition, 
            acked_brokers | {self.broker_id}
        )
        return False  # Partial failure
```

**Broker Connection Management**:

```python
async def connect_to_broker(self, broker_id, host, port):
    # Open TCP connection
    reader, writer = await asyncio.open_connection(host, port)
    self.broker_connections[broker_id] = (reader, writer)
    
    # Start listening task for incoming messages
    task = asyncio.create_task(self._listen_to_broker(broker_id, reader))
    self.replication_tasks.add(task)

async def _listen_to_broker(self, broker_id, reader):
    while True:
        message = await Message.from_reader(reader)
        if message.type == MessageType.REPLICATE:
            # This broker is follower
            await self._handle_replication(broker_id, message)
        elif message.type == MessageType.ACK:
            # This broker is leader receiving ack
            await self._handle_ack(broker_id, message)
```

**Asynchronous Replication**:

```python
# Leader doesn't block on replication
async def replicate_to_followers(...):
    # Send to all replicas in parallel
    tasks = []
    for replica_id in replicas:
        writer = self.broker_connections[replica_id][1]
        task = writer.write(repl_message.to_bytes())
        tasks.append(task)
    
    # Wait for all sends to complete (fast)
    await asyncio.gather(*tasks)
    
    # Then wait for acks (with timeout)
    await self._wait_for_isr_acks(...)
```

---

### 4. Storage System (`storage.py` - 225 lines)

**Purpose**: Persistent message storage and offset management

**Key Components**:

```python
class PartitionStorage:
    def __init__(topic, partition_id, data_dir)
    async def append(message_json) -> int
    async def read(offset) -> str
    async def read_range(start_offset, max_messages) -> List[tuple]
    async def _load_index()
    async def _save_index()

class TopicStorage:
    def __init__(topic, num_partitions, data_dir)
    def get_partition(partition_id) -> PartitionStorage

class OffsetManager:
    def __init__(offset_dir)
    async def commit(consumer_id, topic, partition, offset)
    async def fetch(consumer_id, topic, partition) -> Dict[int, int]
    async def _load_offsets()
    async def _save_offsets()
```

**File System Layout**:

```
/data/
├── topics/
│   └── my-topic/
│       ├── partition_0/
│       │   ├── messages.log       # Newline-delimited JSON
│       │   └── offset_index.json  # {offset: [position, size]}
│       ├── partition_1/
│       │   ├── messages.log
│       │   └── offset_index.json
│       └── partition_2/
│           ├── messages.log
│           └── offset_index.json
└── offsets/
    └── consumer_offsets.json      # {consumer: {topic: {partition: offset}}}
```

**Append-Only Log Implementation**:

```python
async def append(self, message_json: str) -> int:
    async with self.write_lock:  # Thread-safe writes
        # Get current file size (append position)
        if self.log_file.exists():
            file_position = self.log_file.stat().st_size
        else:
            file_position = 0
        
        # Write message with newline
        message_line = message_json + '\n'
        message_bytes = message_line.encode()
        
        async with aiofiles.open(self.log_file, 'ab') as f:
            await f.write(message_bytes)
        
        # Update offset index in memory
        offset = self.current_offset
        self.offset_index[offset] = (file_position, len(message_bytes))
        self.current_offset += 1
        
        # Periodic flush to disk (every 10 messages)
        if offset % 10 == 0:
            await self._save_index()
        
        return offset
```

**messages.log Format**:
```json
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112000.123,"key":"user1","value":{"action":"login"},"offset":0}
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112001.456,"key":"user2","value":{"action":"logout"},"offset":1}
{"type":"PRODUCE","topic":"events","partition":0,"timestamp":1706112002.789,"key":"user3","value":{"action":"view"},"offset":2}
```

**offset_index.json Format**:
```json
{
  "0": [0, 178],      // Offset 0: starts at byte 0, size 178
  "1": [178, 181],    // Offset 1: starts at byte 178, size 181
  "2": [359, 176]     // Offset 2: starts at byte 359, size 176
}
```

**Fast Random Access**:

```python
async def read(self, offset: int) -> Optional[str]:
    if offset not in self.offset_index:
        return None
    
    # Get file position and size from index
    file_position, message_size = self.offset_index[offset]
    
    # Seek to position and read exact bytes
    async with aiofiles.open(self.log_file, 'rb') as f:
        await f.seek(file_position)
        message_bytes = await f.read(message_size)
        return message_bytes.decode().strip()
```

**Offset Manager Implementation**:

```python
# In-memory structure:
self.offsets = {
    "consumer-A": {
        "events": {
            0: 10,   # partition 0 at offset 10
            1: 15,   # partition 1 at offset 15
            2: 8     # partition 2 at offset 8
        },
        "logs": {
            0: 100,
            1: 95,
            2: 103
        }
    },
    "consumer-B": {
        "events": {0: 12, 1: 18, 2: 9}
    }
}

# Persisted to /data/offsets/consumer_offsets.json
```

**Commit Operation**:

```python
async def commit(consumer_id, topic, partition, offset):
    async with self.lock:  # Thread-safe
        # Nested dict creation
        if consumer_id not in self.offsets:
            self.offsets[consumer_id] = {}
        if topic not in self.offsets[consumer_id]:
            self.offsets[consumer_id][topic] = {}
        
        # Update offset
        self.offsets[consumer_id][topic][partition] = offset
        
        # Persist to disk
        await self._save_offsets()
```

---

### 5. Producer Client (`producer_client.py` - 232 lines)

**Purpose**: Async producer for sending messages to brokers

**Key Features**:
- Async TCP connection to broker
- JSON message serialization
- Wait for ACK with offset
- Interactive and batch modes
- Auto-reconnect on failure

**Implementation**:

```python
class ProducerClient:
    def __init__(topic, broker_host, broker_port)
    async def connect()
    async def send(value, key) -> bool
    async def send_batch(messages) -> int
    async def close()
```

**Send Flow**:

```python
async def send(self, value: Dict[str, Any], key: Optional[str]) -> bool:
    # 1. Create message
    message = Message(
        type=MessageType.PRODUCE,
        topic=self.topic,
        key=key,
        value=value,
        producer_id=self.producer_id
    )
    
    # 2. Send to broker
    self.writer.write(message.to_bytes())
    await self.writer.drain()
    
    # 3. Wait for ACK
    ack = await Message.from_reader(self.reader)
    
    # 4. Check success
    if ack and ack.type == MessageType.ACK:
        if ack.value.get('success'):
            offset = ack.value.get('offset')
            partition = ack.partition
            logger.info(f"Sent to {topic}/{partition}@{offset}")
            return True
    
    return False
```

**Interactive Mode**:

```python
async def interactive_mode(topic, broker_host):
    producer = ProducerClient(topic, broker_host)
    await producer.connect()
    
    while True:
        user_input = input("Enter message: ")
        if user_input in ['quit', 'exit']:
            break
        
        # Parse as JSON or plain text
        try:
            value = json.loads(user_input)
        except:
            value = {"message": user_input}
        
        key = input("Enter key (optional): ").strip() or None
        await producer.send(value, key)
    
    await producer.close()
```

---

### 6. Consumer Client (`consumer_client.py` - 303 lines)

**Purpose**: Async consumer with offset tracking

**Key Features**:
- Subscribe to topics
- Receive pushed messages
- Auto-commit offsets (configurable)
- Manual commit support
- Callback-based processing
- From-beginning option

**Implementation**:

```python
class ConsumerClient:
    def __init__(topic, consumer_id, broker_host, 
                 auto_commit=True, auto_commit_interval=5)
    async def connect()
    async def subscribe(from_beginning=False) -> bool
    async def consume(callback: Callable)
    async def commit()
    async def close()
```

**Subscribe Flow**:

```python
async def subscribe(self, from_beginning: bool) -> bool:
    # 1. Send SUBSCRIBE message
    subscribe_msg = Message(
        type=MessageType.SUBSCRIBE,
        topic=self.topic,
        consumer_id=self.consumer_id
    )
    self.writer.write(subscribe_msg.to_bytes())
    await self.writer.drain()
    
    # 2. Wait for ACK with offsets
    ack = await Message.from_reader(self.reader)
    
    if ack and ack.value.get('success'):
        # Get committed offsets from broker
        offsets = ack.value.get('offsets', {})
        
        if from_beginning:
            # Override to start from 0
            self.committed_offsets = {int(p): 0 for p in offsets.keys()}
        else:
            # Resume from last committed
            self.committed_offsets = {int(p): o for p, o in offsets.items()}
        
        return True
    return False
```

**Consume Loop**:

```python
async def consume(self, callback: Callable):
    self.running = True
    
    # Start auto-commit background task
    if self.auto_commit:
        commit_task = asyncio.create_task(self._auto_commit_loop())
    
    while self.running:
        # Receive message from broker (pushed)
        message = await Message.from_reader(self.reader)
        
        if message is None:
            break  # Connection closed
        
        # Track offset
        if message.partition is not None:
            self.consumed_offsets[message.partition] = message.offset
        
        # Call user callback
        if asyncio.iscoroutinefunction(callback):
            await callback(message)
        else:
            callback(message)
    
    # Final commit on shutdown
    if self.consumed_offsets:
        await self.commit()
```

**Auto-Commit Loop**:

```python
async def _auto_commit_loop(self):
    while self.running:
        await asyncio.sleep(self.auto_commit_interval)  # Default: 5s
        
        if self.consumed_offsets:
            await self.commit()

async def commit(self):
    for partition, offset in self.consumed_offsets.items():
        # Only commit if offset advanced
        if offset > self.committed_offsets.get(partition, -1):
            commit_msg = Message(
                type=MessageType.COMMIT_OFFSET,
                topic=self.topic,
                partition=partition,
                offset=offset,
                consumer_id=self.consumer_id
            )
            
            self.writer.write(commit_msg.to_bytes())
            await self.writer.drain()
            
            # Wait for ACK
            ack = await asyncio.wait_for(
                Message.from_reader(self.reader),
                timeout=2.0
            )
            
            if ack and ack.type == MessageType.ACK:
                self.committed_offsets[partition] = offset
```

---

### 7. Container Orchestrator (`orchestrator.py` - 342 lines)

**Purpose**: Docker container lifecycle management

**Key Features**:
- Create ephemeral containers via Docker SDK
- Track container state
- Provide create/stop/logs/list operations
- Auto-cleanup on shutdown

**Implementation**:

```python
class ContainerOrchestrator:
    def __init__()
    async def create_producer(topic, interactive, broker_host) -> ContainerInfo
    async def create_consumer(topic, consumer_id, from_beginning) -> ContainerInfo
    async def stop_container(container_id) -> bool
    async def get_container_logs(container_id, tail) -> str
    async def list_containers() -> List[Dict]
```

**Docker SDK Integration**:

```python
def __init__(self):
    # Connect to Docker daemon
    self.docker_client = docker.from_env()
    self.docker_client.ping()  # Verify connection
    
    # Container tracking
    self.containers: Dict[str, ContainerInfo] = {}
    
    # Ensure network exists
    self._ensure_network()

def _ensure_network(self):
    try:
        self.docker_client.networks.get('yak_network')
    except docker.errors.NotFound:
        self.docker_client.networks.create('yak_network', driver='bridge')
```

**Create Producer Container**:

```python
async def create_producer(topic, interactive, broker_host):
    container_name = f"producer_{topic}_{datetime.now():%Y%m%d_%H%M%S}"
    
    container = self.docker_client.containers.run(
        image="yak_producer:latest",
        name=container_name,
        environment={
            "TOPIC": topic,
            "BROKER_HOST": broker_host
        },
        network='yak_network',
        detach=True,
        remove=True,        # Ephemeral: auto-remove on exit
        stdin_open=interactive,
        tty=interactive
    )
    
    # Track container
    container_info = ContainerInfo(
        container_id=container.id,
        short_id=container.short_id,
        type="producer",
        topic=topic,
        status=container.status,
        created_at=datetime.now()
    )
    
    self.containers[container.id] = container_info
    return container_info
```

**Container State Tracking**:

```python
@dataclass
class ContainerInfo:
    container_id: str      # Full Docker ID
    short_id: str          # First 12 chars
    type: str              # "producer" or "consumer"
    topic: str
    consumer_id: Optional[str]
    status: str            # "running", "exited", etc.
    created_at: datetime

async def _refresh_container_status(self):
    to_remove = []
    
    for container_id, info in self.containers.items():
        try:
            container = self.docker_client.containers.get(container_id)
            info.status = container.status
            
            # Mark for removal if exited
            if info.status in ['exited', 'dead']:
                to_remove.append(container_id)
        except docker.errors.NotFound:
            # Container removed (ephemeral)
            to_remove.append(container_id)
    
    # Clean up tracking
    for container_id in to_remove:
        del self.containers[container_id]
```

---

### 8. REST API (`api.py` - 380 lines)

**Purpose**: FastAPI web service for HTTP/WebSocket access

**Key Features**:
- 9 REST endpoints
- WebSocket for real-time updates
- Serves web dashboard
- CORS enabled
- Background status broadcast

**Implementation**:

```python
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="YetAnotherKafka Orchestrator")
orchestrator = ContainerOrchestrator()
active_websockets: List[WebSocket] = []
```

**API Endpoints**:

```python
@app.get("/")
async def root(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})

@app.post("/api/producer/create")
async def create_producer(req: CreateProducerRequest):
    container_info = await orchestrator.create_producer(
        topic=req.topic,
        interactive=req.interactive,
        broker_host=req.broker_host
    )
    
    # Broadcast to WebSocket clients
    await broadcast_update({
        "type": "container_created",
        "container": {...}
    })
    
    return {"success": True, "container_id": container_info.short_id}

@app.get("/api/containers")
async def list_containers():
    containers = await orchestrator.list_containers()
    return {"success": True, "containers": containers}

@app.post("/api/container/stop")
async def stop_container(req: StopContainerRequest):
    success = await orchestrator.stop_container(req.container_id)
    
    if success:
        await broadcast_update({
            "type": "container_stopped",
            "container_id": req.container_id
        })
    
    return {"success": success}
```

**WebSocket Implementation**:

```python
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_websockets.append(websocket)
    
    # Send initial data
    containers = await orchestrator.list_containers()
    await websocket.send_json({
        "type": "initial_data",
        "containers": containers
    })
    
    try:
        # Keep connection alive
        while True:
            data = await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        active_websockets.remove(websocket)

async def broadcast_update(message: dict):
    for websocket in active_websockets:
        try:
            await websocket.send_json(message)
        except:
            pass  # Client disconnected
```

**Background Status Broadcast**:

```python
async def periodic_status_broadcast():
    while True:
        await asyncio.sleep(5)  # Every 5 seconds
        
        if active_websockets:
            containers = await orchestrator.list_containers()
            stats = orchestrator.get_stats()
            
            await broadcast_update({
                "type": "status_update",
                "containers": containers,
                "stats": stats
            })

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(periodic_status_broadcast())
```

---

### 9. CLI Tool (`cli.py` - 222 lines)

**Purpose**: Click-based command-line interface

**Implementation**:

```python
import click
import httpx
from rich.console import Console
from rich.table import Table

console = Console()

@click.group()
def cli():
    """YetAnotherKafka CLI"""
    pass

@cli.command()
@click.argument('topic')
def producer(topic):
    """Create a producer for TOPIC"""
    with httpx.Client() as client:
        response = client.post(
            "http://localhost:8000/api/producer/create",
            json={"topic": topic}
        )
        data = response.json()
        
        if data['success']:
            console.print(f"[green]✓[/green] Producer created: {data['container_id']}")
        else:
            console.print(f"[red]✗[/red] Failed to create producer")

@cli.command()
def ps():
    """List active containers"""
    with httpx.Client() as client:
        response = client.get("http://localhost:8000/api/containers")
        data = response.json()
        
        table = Table(title="Active Containers")
        table.add_column("ID")
        table.add_column("Type")
        table.add_column("Topic")
        table.add_column("Status")
        
        for container in data['containers']:
            table.add_row(
                container['container_id'],
                container['type'],
                container['topic'],
                container['status']
            )
        
        console.print(table)

@cli.command()
def topics():
    """List all topics"""
    with httpx.Client() as client:
        response = client.get("http://localhost:8000/api/topics")
        data = response.json()
        
        for topic in data['topics']:
            console.print(f"[cyan]{topic['name']}[/cyan]")
            console.print(f"  Producers: {topic['producers']}")
            console.print(f"  Consumers: {topic['consumers']}")
```

---

### 10. Message Protocol (`message.py` - 117 lines)

**Purpose**: Type-safe message serialization with Pydantic

**Implementation**:

```python
from pydantic import BaseModel, Field
from enum import Enum

class MessageType(str, Enum):
    PRODUCE = "PRODUCE"
    SUBSCRIBE = "SUBSCRIBE"
    COMMIT_OFFSET = "COMMIT_OFFSET"
    FETCH_OFFSET = "FETCH_OFFSET"
    ACK = "ACK"
    METADATA = "METADATA"
    REPLICATE = "REPLICATE"

class Message(BaseModel):
    type: MessageType
    topic: str
    partition: Optional[int] = None
    timestamp: float = Field(default_factory=lambda: datetime.now().timestamp())
    key: Optional[str] = None
    value: Optional[Dict[str, Any]] = None
    offset: Optional[int] = None
    headers: Dict[str, str] = Field(default_factory=dict)
    producer_id: Optional[str] = None
    consumer_id: Optional[str] = None
    broker_id: Optional[int] = None
    
    def to_bytes(self) -> bytes:
        json_str = self.model_dump_json()
        length = len(json_str.encode())
        return length.to_bytes(4, byteorder='big') + json_str.encode()
    
    @classmethod
    async def from_reader(cls, reader) -> Optional['Message']:
        # Read 4-byte length prefix
        length_bytes = await reader.read(4)
        if not length_bytes:
            return None
        
        length = int.from_bytes(length_bytes, byteorder='big')
        
        # Read message
        message_bytes = await reader.read(length)
        return cls.model_validate_json(message_bytes.decode())
```

**Wire Protocol**:

```
┌────────────────────────────────────────┐
│  4 bytes: length (big-endian)          │
├────────────────────────────────────────┤
│  N bytes: JSON message                  │
│  {                                      │
│    "type": "PRODUCE",                   │
│    "topic": "events",                   │
│    "value": {"msg": "hello"}            │
│  }                                      │
└────────────────────────────────────────┘
```

---

## 📦 Docker Architecture

### Container Services

**docker-compose.yml** defines 5 services:

1. **zookeeper**: Coordination service
2. **broker-1**: Broker with BROKER_ID=0
3. **broker-2**: Broker with BROKER_ID=1
4. **broker-3**: Broker with BROKER_ID=2
5. **orchestrator**: REST API + WebSocket + UI

**Dynamic Containers** (ephemeral, created on-demand):
- **Producers**: Created via API/CLI
- **Consumers**: Created via API/CLI

### Network Topology

```
yak_network (bridge)
├── zookeeper (6969)
├── broker-1 (4200)
├── broker-2 (4201)
├── broker-3 (4202)
├── orchestrator (8000)
└── [dynamic containers]
```

### Volume Mounts

```yaml
volumes:
  broker1_data:         # /data on broker-1
  broker2_data:         # /data on broker-2
  broker3_data:         # /data on broker-3
  
orchestrator:
  volumes:
    - /var/run/docker.sock:/var/run/docker.sock  # Docker control
```

---

## 🔄 Complete Data Flow Examples

### Example 1: Producer → Broker → Consumer

```
PRODUCER                    BROKER-1                   CONSUMER
────────                    ────────                   ────────

1. Connect to broker-1:4200
   │
   ├─→ TCP handshake
   │
2. Create message:
   {type: PRODUCE,
    topic: "events",
    key: "user123",
    value: {action: "login"}}
   │
   ├─→ to_bytes()
   │   [4 bytes length][JSON]
   │
   ├─→ Send over socket ──────→ 3. Receive message
   │                                 │
   │                                 ├─→ from_reader()
   │                                 │
   │                                 ├─→ route_message()
   │                                 │
   │                                 ├─→ handle_produce()
   │                                 │
   │                                 ├─→ Calculate partition
   │                                 │   hash("user123") % 3 = 1
   │                                 │
   │                                 ├─→ Check leadership
   │                                 │   Am I leader of partition 1? YES
   │                                 │
   │                                 ├─→ Write to storage
   │                                 │   append("/data/topics/events/partition_1/messages.log")
   │                                 │   offset = 42
   │                                 │
   │                                 ├─→ Replicate to followers
   │                                 │   send REPLICATE to broker-2
   │                                 │   wait for ACK (5s timeout)
   │                                 │   success = True
   │                                 │
   │                                 ├─→ Push to consumers
   │                                 │
   │                                 │                          4. Consumer receives push
   │                                 │                             │
   │                                 ├─────────────────────────→  ├─→ from_reader()
   │                                 │                             │
   │                                 │                             ├─→ Call callback
   │                                 │                             │   process_message(message)
   │                                 │                             │
   │                                 │                             ├─→ Track offset
   │                                 │                             │   consumed_offsets[1] = 42
   │                                 │                             │
   │                                 │                             ├─→ (5s later) Auto-commit
   │                                 │                             │   send COMMIT_OFFSET
   │                                 │                             │
   │                                 ├←────────────────────────────┤
   │                                 │
   │                                 ├─→ Save offset
   │                                 │   offsets["consumer-A"]["events"][1] = 42
   │                                 │
   │                                 ├─→ Create ACK
   │                                 │   {type: ACK, success: true,
5. Receive ACK ←────────────────────┤    offset: 42, partition: 1}
   │
   ├─→ Log success
   │   "Message sent to events/1@42"
   │
   └─→ Return True
```

---

## 🎯 Design Decisions Explained

### Why Asyncio?

**Decision**: Use Python asyncio for all I/O

**Pros**:
- Single-threaded (no GIL contention)
- Handle 1000s of concurrent connections
- Clean async/await syntax
- Native Python feature

**Cons**:
- Steeper learning curve
- Must use async libraries
- Debugging is harder

**Verdict**: ✅ Worth it for performance

### Why JSON over Binary?

**Decision**: Use JSON for serialization

**Pros**:
- Human-readable
- Easy debugging
- Language-agnostic
- Pydantic type safety

**Cons**:
- Larger size than Protobuf/Avro
- Slower serialization
- No schema evolution

**Verdict**: ✅ Good for learning/development

### Why Ephemeral Containers?

**Decision**: Use `--rm` flag for clients

**Pros**:
- Auto-cleanup
- No orphaned containers
- Stateless design
- Cleaner resource management

**Cons**:
- Logs lost on exit
- Can't inspect stopped containers

**Verdict**: ✅ Matches microservices best practices

### Why 3 Brokers?

**Decision**: Default to 3-broker cluster

**Pros**:
- Minimum for HA (can lose 1)
- Realistic setup
- Demonstrates distribution

**Cons**:
- Higher resource usage
- More complex

**Verdict**: ✅ Best balance for learning

---

## 🧪 Testing Strategy (Planned)

### Unit Tests

```python
# Test partition assignment
def test_partition_assignment():
    pm = PartitionManager(0, 3, 2)
    pm.create_topic("test", 3, "/tmp")
    assert pm.get_leader("test", 0) == 0
    assert pm.get_leader("test", 1) == 1

# Test offset management
async def test_offset_commit():
    om = OffsetManager("/tmp")
    await om.commit("consumer-A", "events", 0, 42)
    offsets = await om.fetch("consumer-A", "events")
    assert offsets[0] == 42
```

### Integration Tests

```python
# Test producer → consumer flow
async def test_end_to_end():
    producer = ProducerClient("test")
    consumer = ConsumerClient("test")
    
    await producer.send({"msg": "hello"})
    
    received = []
    async def callback(msg):
        received.append(msg.value)
    
    await consumer.consume(callback)
    assert len(received) == 1
    assert received[0]["msg"] == "hello"
```

---

## 📊 Performance Characteristics

### Message Throughput

**Expected Performance** (not benchmarked):
- Single broker: ~1,000-5,000 msg/sec
- 3-broker cluster: ~3,000-15,000 msg/sec
- Limited by: Python GIL, JSON serialization, disk I/O

### Latency

**Expected Latency**:
- Producer send: 5-20ms (including replication)
- Consumer receive: <1ms (pushed)
- Offset commit: 1-5ms

### Scalability Limits

**Current Limits**:
- Brokers: 3 (hardcoded in many places)
- Partitions: 3 per topic (configurable)
- Replication factor: 2 (configurable)
- Concurrent connections: ~1,000 per broker

---

## ⚠️ Known Limitations

### Not Implemented
- ❌ Consumer groups (multi-consumer rebalancing)
- ❌ Message compression
- ❌ TLS/SSL
- ❌ Authentication
- ❌ Schema registry
- ❌ Transactions
- ❌ Exactly-once semantics

### Type Safety Issues
- Some Optional types not properly checked
- Writer attributes in clients need None checks
- Config value access could be more type-safe

### Testing Gaps
- ❌ No unit tests
- ❌ No integration tests
- ❌ No benchmarks
- ❌ No chaos tests

### Production Concerns
- No structured logging
- No metrics export
- No health checks
- No graceful shutdown
- No backpressure handling
- No rate limiting

---

## 🚀 Future Enhancements

### High Priority
1. **Consumer Groups**: Partition rebalancing for multiple consumers
2. **Test Suite**: Unit + integration tests
3. **Type Safety**: Fix all Optional warnings
4. **Health Checks**: `/health` and `/ready` endpoints
5. **Graceful Shutdown**: SIGTERM handling

### Medium Priority
6. **Metrics**: Prometheus export
7. **Admin API**: Create/delete topics via REST
8. **Compression**: gzip, snappy support
9. **Structured Logging**: JSON logs with trace IDs
10. **Connection Pooling**: Reuse broker connections

### Low Priority
11. **Authentication**: SASL/SCRAM
12. **TLS/SSL**: Encrypted communication
13. **Schema Registry**: Avro/Protobuf validation
14. **Transactions**: Exactly-once semantics
15. **Kubernetes**: Helm charts and operators

---

## 📚 Code Statistics

### Module Breakdown

| Module | Lines | Purpose |
|--------|-------|---------|
| broker_server.py | 384 | Main broker logic |
| orchestrator.py | 342 | Container management |
| api.py | 380 | REST API + WebSocket |
| replication.py | 236 | Replication protocol |
| consumer_client.py | 303 | Consumer implementation |
| producer_client.py | 232 | Producer implementation |
| storage.py | 225 | File storage + offsets |
| cli.py | 222 | CLI tool |
| zookeeper_server.py | 215 | Leader election |
| partition_manager.py | 183 | Partition logic |
| message.py | 117 | Message models |
| config.py | 73 | Config loader |
| protocol.py | 60 | Protocol utilities |

**Total**: ~3,000 lines across 20 modules

---

## 🎓 Learning Outcomes

This project demonstrates:

1. **Distributed Systems**: Consensus, replication, partitioning
2. **Async Programming**: Event loops, coroutines, concurrency
3. **Network Protocols**: TCP, framing, serialization
4. **File Systems**: Append-only logs, indexing, persistence
5. **Containerization**: Docker, compose, orchestration
6. **API Design**: REST, WebSocket, CLI patterns
7. **Message Brokers**: Kafka-like architecture

---

**This document serves as the complete technical reference for YetAnotherKafka v2.0.**
