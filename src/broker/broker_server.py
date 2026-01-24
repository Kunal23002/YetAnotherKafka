"""
Async Broker Server with Partitioning and Replication

This is the main broker implementation that handles:
- Producer requests (PRODUCE)
- Consumer requests (SUBSCRIBE, CONSUME)
- Offset management (COMMIT_OFFSET, FETCH_OFFSET)
- Replication to followers
"""
import asyncio
import logging
import sys
from typing import Dict, Set, Optional
from src.common.config import config
from src.common.message import Message, MessageType, OffsetCommitRequest, OffsetFetchRequest, OffsetFetchResponse
from src.common.protocol import ErrorCode, ProtocolError
from src.broker.partition_manager import PartitionManager
from src.broker.storage import OffsetManager
from src.broker.replication import ReplicationManager

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class BrokerServer:
    """
    Main broker server handling all client and broker connections
    """
    
    def __init__(self, broker_id: int):
        self.broker_id = broker_id
        
        # Load configuration
        config.load()
        
        # Server configuration
        self.host = "0.0.0.0"
        self.port = config.get('cluster.brokers.base_port', 4200) + broker_id
        
        # Partition manager
        num_brokers = config.get('cluster.brokers.count', 3)
        replication_factor = config.get('cluster.brokers.replication_factor', 2)
        self.partition_manager = PartitionManager(
            broker_id, num_brokers, replication_factor
        )
        
        # Offset manager
        offset_dir = config.get('storage.offset_dir', '/data/offsets')
        self.offset_manager = OffsetManager(offset_dir)
        
        # Replication manager
        self.replication_manager = ReplicationManager(broker_id, self.partition_manager)
        
        # Active consumer subscriptions: (reader, writer) -> set of topics
        self.consumer_subscriptions: Dict[tuple, Set[str]] = {}
        
        # Server state
        self.server = None
        self.running = False
    
    async def start(self):
        """Start the broker server"""
        logger.info(f"Starting broker {self.broker_id} on {self.host}:{self.port}")
        
        # Start server
        self.server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port
        )
        
        self.running = True
        logger.info(f"Broker {self.broker_id} ready and listening on port {self.port}")
        
        # Connect to other brokers for replication
        await self._connect_to_other_brokers()
        
        async with self.server:
            await self.server.serve_forever()
    
    async def _connect_to_other_brokers(self):
        """Connect to other brokers in the cluster for replication"""
        num_brokers = config.get('cluster.brokers.count', 3)
        base_port = config.get('cluster.brokers.base_port', 4200)
        
        for other_broker_id in range(num_brokers):
            if other_broker_id == self.broker_id:
                continue
            
            # In Docker, brokers are named broker-1, broker-2, etc.
            host = f"broker-{other_broker_id + 1}"
            port = base_port + other_broker_id
            
            # Try to connect (may fail if other broker not ready yet)
            try:
                await self.replication_manager.connect_to_broker(other_broker_id, host, port)
            except Exception as e:
                logger.warning(f"Could not connect to broker {other_broker_id}: {e}")
    
    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle a client connection"""
        addr = writer.get_extra_info('peername')
        logger.info(f"New connection from {addr}")
        
        try:
            while True:
                # Read message
                message = await Message.from_reader(reader)
                if message is None:
                    # Connection closed
                    break
                
                # Route message based on type
                response = await self.route_message(message, reader, writer)
                
                # Send response if provided
                if response:
                    writer.write(response.to_bytes())
                    await writer.drain()
        
        except Exception as e:
            logger.error(f"Error handling client {addr}: {e}")
        
        finally:
            # Clean up consumer subscription if any
            conn_key = (reader, writer)
            if conn_key in self.consumer_subscriptions:
                del self.consumer_subscriptions[conn_key]
            
            writer.close()
            await writer.wait_closed()
            logger.info(f"Connection closed: {addr}")
    
    async def route_message(self, message: Message, reader, writer) -> Optional[Message]:
        """Route message to appropriate handler"""
        
        if message.type == MessageType.PRODUCE:
            return await self.handle_produce(message)
        
        elif message.type == MessageType.SUBSCRIBE:
            return await self.handle_subscribe(message, reader, writer)
        
        elif message.type == MessageType.COMMIT_OFFSET:
            return await self.handle_commit_offset(message)
        
        elif message.type == MessageType.FETCH_OFFSET:
            return await self.handle_fetch_offset(message)
        
        elif message.type == MessageType.METADATA:
            return await self.handle_metadata(message)
        
        else:
            logger.warning(f"Unknown message type: {message.type}")
            return Message(
                type=MessageType.ACK,
                topic="",
                value={"error": "Unknown message type"}
            )
    
    async def handle_produce(self, message: Message) -> Message:
        """Handle PRODUCE request from producer"""
        topic = message.topic
        key = message.key
        
        # Auto-create topic if configured
        if topic not in self.partition_manager.get_all_topics():
            auto_create = config.get('topics.auto_create', True)
            if auto_create:
                default_partitions = config.get('topics.default_partitions', 3)
                data_dir = config.get('storage.data_dir', '/data/topics')
                self.partition_manager.create_topic(topic, default_partitions, data_dir)
                logger.info(f"Auto-created topic '{topic}' with {default_partitions} partitions")
            else:
                return Message(
                    type=MessageType.ACK,
                    topic=topic,
                    value={"success": False, "error": "Topic not found"}
                )
        
        # Determine partition
        partition = self.partition_manager.get_partition_for_key(topic, key)
        message.partition = partition
        
        # Check if this broker is the leader for this partition
        if not self.partition_manager.is_leader(topic, partition):
            leader_broker_id = self.partition_manager.get_leader(topic, partition)
            return Message(
                type=MessageType.ACK,
                topic=topic,
                partition=partition,
                value={
                    "success": False,
                    "error": "Not partition leader",
                    "leader_broker_id": leader_broker_id
                }
            )
        
        # Write to storage
        storage = self.partition_manager.get_storage(topic)
        if not storage:
            return Message(
                type=MessageType.ACK,
                topic=topic,
                value={"success": False, "error": "Storage not available"}
            )
        
        partition_storage = storage.get_partition(partition)
        if not partition_storage:
            return Message(
                type=MessageType.ACK,
                topic=topic,
                partition=partition,
                value={"success": False, "error": "Partition storage not available"}
            )
        
        # Append to log
        offset = await partition_storage.append(message.to_json())
        message.offset = offset
        
        logger.info(f"Produced message to {topic}/{partition} at offset {offset}")
        
        # Replicate to followers
        replication_success = await self.replication_manager.replicate_to_followers(
            topic, partition, message
        )
        
        # Notify subscribed consumers
        await self.notify_consumers(topic, message)
        
        # Send acknowledgment
        return Message(
            type=MessageType.ACK,
            topic=topic,
            partition=partition,
            offset=offset,
            value={
                "success": True,
                "offset": offset,
                "replicated": replication_success
            }
        )
    
    async def handle_subscribe(self, message: Message, reader, writer) -> Message:
        """Handle SUBSCRIBE request from consumer"""
        topic = message.topic
        consumer_id = message.consumer_id
        
        logger.info(f"Consumer {consumer_id} subscribing to topic '{topic}'")
        
        # Track subscription
        conn_key = (reader, writer)
        if conn_key not in self.consumer_subscriptions:
            self.consumer_subscriptions[conn_key] = set()
        self.consumer_subscriptions[conn_key].add(topic)
        
        # Get consumer's committed offsets
        offsets = await self.offset_manager.fetch(consumer_id, topic)
        
        # Return subscription confirmation with current offsets
        return Message(
            type=MessageType.ACK,
            topic=topic,
            consumer_id=consumer_id,
            value={
                "success": True,
                "subscribed": True,
                "offsets": offsets
            }
        )
    
    async def handle_commit_offset(self, message: Message) -> Message:
        """Handle COMMIT_OFFSET request from consumer"""
        consumer_id = message.consumer_id
        topic = message.topic
        partition = message.partition
        offset = message.offset
        
        await self.offset_manager.commit(consumer_id, topic, partition, offset)
        
        logger.debug(f"Committed offset {offset} for consumer {consumer_id} on {topic}/{partition}")
        
        return Message(
            type=MessageType.ACK,
            topic=topic,
            partition=partition,
            consumer_id=consumer_id,
            value={"success": True, "committed_offset": offset}
        )
    
    async def handle_fetch_offset(self, message: Message) -> Message:
        """Handle FETCH_OFFSET request from consumer"""
        consumer_id = message.consumer_id
        topic = message.topic
        partition = message.partition
        
        offsets = await self.offset_manager.fetch(consumer_id, topic, partition)
        
        return Message(
            type=MessageType.ACK,
            topic=topic,
            consumer_id=consumer_id,
            value={"success": True, "offsets": offsets}
        )
    
    async def handle_metadata(self, message: Message) -> Message:
        """Handle METADATA request (topic/partition info)"""
        topics = self.partition_manager.get_all_topics()
        
        metadata = {}
        for topic in topics:
            num_partitions = self.partition_manager.get_topic_partitions(topic)
            metadata[topic] = {
                "partitions": num_partitions,
                "leaders": {}
            }
            
            for partition_id in range(num_partitions):
                leader = self.partition_manager.get_leader(topic, partition_id)
                metadata[topic]["leaders"][partition_id] = leader
        
        return Message(
            type=MessageType.ACK,
            topic="",
            value={"topics": metadata, "broker_id": self.broker_id}
        )
    
    async def notify_consumers(self, topic: str, message: Message):
        """Notify all subscribed consumers of a new message"""
        tasks = []
        
        for (reader, writer), topics in list(self.consumer_subscriptions.items()):
            if topic in topics:
                task = asyncio.create_task(self._send_to_consumer(writer, message))
                tasks.append(task)
        
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
    
    async def _send_to_consumer(self, writer, message: Message):
        """Send message to a consumer"""
        try:
            writer.write(message.to_bytes())
            await writer.drain()
        except Exception as e:
            logger.error(f"Error sending to consumer: {e}")
    
    async def shutdown(self):
        """Shutdown the broker"""
        logger.info(f"Shutting down broker {self.broker_id}")
        self.running = False
        
        # Shutdown replication
        await self.replication_manager.shutdown()
        
        # Close server
        if self.server:
            self.server.close()
            await self.server.wait_closed()


async def main():
    """Main entry point"""
    # Get broker ID from environment or command line
    import os
    broker_id = int(os.getenv('BROKER_ID', '0'))
    
    if len(sys.argv) > 1:
        broker_id = int(sys.argv[1])
    
    broker = BrokerServer(broker_id)
    
    try:
        await broker.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
        await broker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
