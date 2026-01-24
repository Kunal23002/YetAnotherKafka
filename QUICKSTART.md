# YetAnotherKafka - Quick Start Guide

## Get Started in 3 Minutes

### Step 1: Build the Project
```bash
# Build all Docker images
make build

# Build producer/consumer images
make build-clients
```

This will take 2-3 minutes on first run.

### Step 2: Start the Cluster
```bash
# Start Zookeeper + 3 Brokers + Orchestrator
make up
```

Wait ~10 seconds for all services to initialize.

### Step 3: Open the Dashboard
Open your browser to: **http://localhost:8000**

---

## First Message in 60 Seconds

### Option A: Using the Web Dashboard
1. Go to http://localhost:8000
2. In "Create New Container" section:
   - Under **Producer**, enter topic: `test`
   - Click "Create Producer"
3. In "Create New Container" section:
   - Under **Consumer**, enter topic: `test`
   - Check "From beginning" checkbox
   - Click "Create Consumer"
4. Watch the dashboard update with active containers!

### Option B: Using the CLI
```bash
# Terminal 1: Create and run consumer
yak consumer test --from-beginning

# Terminal 2: Create and run producer
yak producer test

# Type messages in Terminal 2, see them in Terminal 1!
```

### Option C: Using the REST API
```bash
# Create producer
curl -X POST http://localhost:8000/api/producer/create \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","interactive":true}'

# Create consumer  
curl -X POST http://localhost:8000/api/consumer/create \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","from_beginning":true}'

# List containers
curl http://localhost:8000/api/containers | jq
```

---

## Common Commands

```bash
# See what's running
make ps

# View cluster logs
make logs

# Stop everything
make down

# Clean up completely (removes data)
make clean

# Get help
make help
```

---

## Troubleshooting

### "Connection refused" errors
Wait 10-15 seconds after `make up` for all services to start.

### "Image not found" errors
Run `make build` and `make build-clients` first.

### Check if services are running
```bash
docker-compose ps
```

All services should show "Up" status.

### View service logs
```bash
# All logs
docker-compose logs

# Specific service
docker-compose logs broker-1
docker-compose logs orchestrator
```

---

## Next Steps

1. **Explore the Dashboard**: http://localhost:8000
   - View real-time stats
   - Create multiple producers/consumers
   - Monitor topics and containers

2. **Try Different Topics**:
   ```bash
   yak producer orders
   yak consumer orders
   ```

3. **Test Partitioning**:
   - Messages are automatically distributed across 3 partitions
   - Messages with the same key go to the same partition

4. **Test Replication**:
   - Data is replicated across all 3 brokers
   - Try stopping a broker: `docker stop yak_broker_2`
   - System continues working!

5. **Read the Full README**: See README.md for complete documentation

---

## Architecture Overview

```
Zookeeper (Port 6969)
    ↓
Broker Cluster
├── Broker-1 (Leader) - Port 4200
├── Broker-2 (Replica) - Port 4201
└── Broker-3 (Replica) - Port 4202
    ↓
Orchestrator (Port 8000)
├── REST API
├── Web Dashboard
└── WebSocket Updates
    ↓
Dynamic Containers
├── Producers (ephemeral)
└── Consumers (ephemeral)
```

---

**You're ready to go! 🚀**

Visit http://localhost:8000 to start sending messages!
