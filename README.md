PES University UE20CS322 Big Data project 2022
Replication of Kafka Streaming Service

# YetAnotherKafka

A simplified implementation of Apache Kafka's core concepts using Python sockets. This project demonstrates the fundamental principles of distributed messaging systems through a lightweight, educational implementation.

## Overview

YetAnotherKafka is a learning project that implements basic Kafka-like functionality including:
- Topic-based messaging
- Producer-Consumer architecture
- Message persistence
- Basic fault tolerance
- Zookeeper-based coordination

## Prerequisites

- Python 3.x
- Basic understanding of networking concepts
- Multiple terminal windows for running different components

## Project Structure

```
YetAnotherKafka/
├── zookeeper.py    # Coordinator for broker leadership
├── broker.py       # Main message broker
├── producer.py     # Message producer
├── consumer.py     # Message consumer
└── README.md       # This file
```

## How It Works

The system consists of four main components:

1. **Zookeeper**: Manages broker leadership and handles failover scenarios
2. **Broker**: Handles message storage and distribution
3. **Producer**: Sends messages to topics
4. **Consumer**: Receives messages from topics

## Running the System

### 1. Start Zookeeper
```bash
python zookeeper.py
```

### 2. Start the Broker
```bash
python broker.py
```

### 3. Start Consumers
```bash
# Basic consumer
python consumer.py topic_name

# Consumer reading from beginning
python consumer.py topic_name --from-beginning

# Default topic consumer
python consumer.py
```

### 4. Start Producers
```bash
# Producer for specific topic
python producer.py topic_name

# Default topic producer
python producer.py
```

## Example Usage

1. Open four terminal windows
2. Start each component in a separate terminal
3. Create a producer for topic "test":
   ```bash
   python producer.py test
   ```
4. Create a consumer for topic "test":
   ```bash
   python consumer.py test
   ```
5. Type messages in the producer terminal
6. Watch them appear in the consumer terminal

## Features

- Topic-based message organization
- Message persistence in topic-specific files
- Consumer ability to read from topic beginning
- Basic fault tolerance and reconnection logic
- Real-time message delivery
- Simple acknowledgment system

## Limitations

This is a simplified implementation and lacks many features of Apache Kafka:
- No message partitioning
- No message compression
- Limited error handling
- No message retention policies
- No security features

## Learning Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Python Socket Programming](https://docs.python.org/3/library/socket.html)
- [Distributed Systems Concepts](https://en.wikipedia.org/wiki/Distributed_system)

## Contributing

Feel free to submit issues and enhancement requests!

## License

This project is open source and available under the MIT License.