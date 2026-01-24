"""Replication logic for broker-to-broker communication"""
import asyncio
import logging
from typing import Dict, Set, Optional
from src.common.message import Message, MessageType
from src.broker.partition_manager import PartitionManager

logger = logging.getLogger(__name__)


class ReplicationManager:
    """
    Manages replication between leader and follower brokers
    
    Leader responsibilities:
    - Replicate messages to followers
    - Track ISR (In-Sync Replicas)
    - Wait for acknowledgments
    
    Follower responsibilities:
    - Receive replicated messages
    - Acknowledge successful writes
    - Report lag to leader
    """
    
    def __init__(self, broker_id: int, partition_manager: PartitionManager):
        self.broker_id = broker_id
        self.partition_manager = partition_manager
        
        # Connections to other brokers: broker_id -> (reader, writer)
        self.broker_connections: Dict[int, tuple] = {}
        
        # Replication tasks
        self.replication_tasks: Set[asyncio.Task] = set()
        
        # Pending replication confirmations
        # (topic, partition, offset) -> Set[broker_ids that acknowledged]
        self.pending_acks: Dict[tuple, Set[int]] = {}
        
        # Lock for ack tracking
        self.ack_lock = asyncio.Lock()
    
    async def connect_to_broker(self, broker_id: int, host: str, port: int):
        """Establish connection to another broker"""
        try:
            reader, writer = await asyncio.open_connection(host, port)
            self.broker_connections[broker_id] = (reader, writer)
            logger.info(f"Connected to broker {broker_id} at {host}:{port}")
            
            # Start listening for messages from this broker
            task = asyncio.create_task(self._listen_to_broker(broker_id, reader))
            self.replication_tasks.add(task)
            
        except Exception as e:
            logger.error(f"Failed to connect to broker {broker_id}: {e}")
    
    async def _listen_to_broker(self, broker_id: int, reader):
        """Listen for messages from a broker (for followers)"""
        try:
            while True:
                message = await Message.from_reader(reader)
                if message is None:
                    break
                
                await self._handle_broker_message(broker_id, message)
        
        except Exception as e:
            logger.error(f"Error listening to broker {broker_id}: {e}")
        finally:
            # Clean up connection
            if broker_id in self.broker_connections:
                _, writer = self.broker_connections[broker_id]
                writer.close()
                await writer.wait_closed()
                del self.broker_connections[broker_id]
    
    async def _handle_broker_message(self, broker_id: int, message: Message):
        """Handle a message received from another broker"""
        
        if message.type == MessageType.REPLICATE:
            # This broker is a follower, receiving replicated data
            await self._handle_replication(broker_id, message)
        
        elif message.type == MessageType.ACK:
            # This broker is a leader, receiving acknowledgment
            await self._handle_ack(broker_id, message)
    
    async def _handle_replication(self, leader_broker_id: int, message: Message):
        """Handle replicated message as a follower"""
        topic = message.topic
        partition = message.partition
        
        # Verify this broker is a replica for this partition
        if not self.partition_manager.is_replica(topic, partition):
            logger.warning(f"Received replication for non-replica partition {topic}/{partition}")
            return
        
        # Write to local storage
        storage = self.partition_manager.get_storage(topic)
        if storage:
            partition_storage = storage.get_partition(partition)
            if partition_storage:
                offset = await partition_storage.append(message.to_json())
                logger.debug(f"Replicated message to {topic}/{partition} at offset {offset}")
                
                # Send acknowledgment back to leader
                await self._send_ack(leader_broker_id, topic, partition, offset)
    
    async def _send_ack(self, leader_broker_id: int, topic: str, partition: int, offset: int):
        """Send acknowledgment to leader broker"""
        if leader_broker_id not in self.broker_connections:
            logger.warning(f"No connection to leader broker {leader_broker_id}")
            return
        
        _, writer = self.broker_connections[leader_broker_id]
        
        ack_message = Message(
            type=MessageType.ACK,
            topic=topic,
            partition=partition,
            offset=offset,
            broker_id=self.broker_id
        )
        
        writer.write(ack_message.to_bytes())
        await writer.drain()
    
    async def _handle_ack(self, follower_broker_id: int, message: Message):
        """Handle acknowledgment from a follower as a leader"""
        topic = message.topic
        partition = message.partition
        offset = message.offset
        
        key = (topic, partition, offset)
        
        async with self.ack_lock:
            if key in self.pending_acks:
                self.pending_acks[key].add(follower_broker_id)
                logger.debug(f"Received ack from broker {follower_broker_id} for {topic}/{partition}@{offset}")
    
    async def replicate_to_followers(self, topic: str, partition: int, message: Message) -> bool:
        """
        Replicate a message to follower brokers
        
        Returns True if replication succeeded (enough ISR acks received)
        """
        # Get replica brokers for this partition
        replicas = self.partition_manager.get_replicas(topic, partition)
        
        if not replicas:
            # No replicas, replication succeeds trivially
            return True
        
        # Create replication message
        repl_message = Message(
            type=MessageType.REPLICATE,
            topic=message.topic,
            partition=message.partition,
            key=message.key,
            value=message.value,
            offset=message.offset,
            broker_id=self.broker_id
        )
        
        # Send to all replica brokers
        sent_to = []
        for replica_broker_id in replicas:
            if replica_broker_id in self.broker_connections:
                _, writer = self.broker_connections[replica_broker_id]
                try:
                    writer.write(repl_message.to_bytes())
                    await writer.drain()
                    sent_to.append(replica_broker_id)
                except Exception as e:
                    logger.error(f"Failed to replicate to broker {replica_broker_id}: {e}")
        
        if not sent_to:
            logger.warning(f"No replicas available for {topic}/{partition}")
            return False
        
        # Wait for acknowledgments
        key = (topic, partition, message.offset)
        async with self.ack_lock:
            self.pending_acks[key] = set()
        
        # Wait for minimum ISR acks (with timeout)
        try:
            await asyncio.wait_for(
                self._wait_for_isr_acks(key, sent_to),
                timeout=5.0
            )
            return True
        
        except asyncio.TimeoutError:
            logger.warning(f"Replication timeout for {topic}/{partition}@{message.offset}")
            
            # Update ISR to only include brokers that acknowledged
            async with self.ack_lock:
                acked_brokers = self.pending_acks.get(key, set())
                self.partition_manager.update_isr(topic, partition, acked_brokers | {self.broker_id})
                
                # Clean up
                if key in self.pending_acks:
                    del self.pending_acks[key]
            
            return False
    
    async def _wait_for_isr_acks(self, key: tuple, sent_to: list):
        """Wait until minimum ISR replicas have acknowledged"""
        # For simplicity, wait for at least half of replicas
        min_acks = max(1, len(sent_to) // 2)
        
        while True:
            async with self.ack_lock:
                acks = self.pending_acks.get(key, set())
                if len(acks) >= min_acks:
                    # Enough acks received
                    del self.pending_acks[key]
                    return
            
            await asyncio.sleep(0.1)
    
    async def shutdown(self):
        """Shutdown replication manager"""
        # Cancel all tasks
        for task in self.replication_tasks:
            task.cancel()
        
        # Close all connections
        for broker_id, (reader, writer) in self.broker_connections.items():
            writer.close()
            await writer.wait_closed()
        
        self.broker_connections.clear()
        self.replication_tasks.clear()
