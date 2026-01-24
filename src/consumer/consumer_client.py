"""
Async Consumer Client with Offset Management

Consumes messages from broker topics with automatic offset tracking
"""
import asyncio
import logging
import sys
import uuid
from typing import Optional, Callable, Any
from src.common.config import config
from src.common.message import Message, MessageType

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ConsumerClient:
    """
    Async consumer client for receiving messages from topics
    
    Features:
    - Automatic offset management
    - Auto-commit or manual commit
    - Subscribe to topics
    - Read from beginning option
    """
    
    def __init__(
        self,
        topic: str,
        consumer_id: Optional[str] = None,
        broker_host: str = "broker-1",
        broker_port: int = 4200,
        auto_commit: bool = True,
        auto_commit_interval: int = 5
    ):
        self.topic = topic
        self.consumer_id = consumer_id or str(uuid.uuid4())[:8]
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.auto_commit = auto_commit
        self.auto_commit_interval = auto_commit_interval
        
        # Connection
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.connected = False
        
        # Offset tracking: partition -> latest consumed offset
        self.consumed_offsets: dict = {}
        self.committed_offsets: dict = {}
        
        # Background tasks
        self.tasks = set()
        self.running = False
    
    async def connect(self):
        """Connect to broker"""
        try:
            logger.info(f"Connecting to broker at {self.broker_host}:{self.broker_port}")
            self.reader, self.writer = await asyncio.open_connection(
                self.broker_host,
                self.broker_port
            )
            self.connected = True
            logger.info(f"Consumer {self.consumer_id} connected to broker")
        
        except Exception as e:
            logger.error(f"Failed to connect to broker: {e}")
            raise
    
    async def subscribe(self, from_beginning: bool = False):
        """
        Subscribe to the topic
        
        Args:
            from_beginning: If True, start consuming from offset 0
        """
        if not self.connected:
            await self.connect()
        
        # Send subscribe message
        subscribe_msg = Message(
            type=MessageType.SUBSCRIBE,
            topic=self.topic,
            consumer_id=self.consumer_id
        )
        
        self.writer.write(subscribe_msg.to_bytes())
        await self.writer.drain()
        
        # Wait for acknowledgment
        ack = await Message.from_reader(self.reader)
        
        if ack and ack.type == MessageType.ACK:
            if ack.value and ack.value.get('success'):
                # Get committed offsets
                offsets = ack.value.get('offsets', {})
                
                if from_beginning:
                    # Override to start from beginning
                    self.committed_offsets = {int(p): 0 for p in offsets.keys()}
                else:
                    self.committed_offsets = {int(p): o for p, o in offsets.items()}
                
                logger.info(f"Subscribed to topic '{self.topic}' with offsets: {self.committed_offsets}")
                return True
            else:
                error = ack.value.get('error') if ack.value else 'Unknown error'
                logger.error(f"Failed to subscribe: {error}")
                return False
        
        logger.error("No acknowledgment received for subscription")
        return False
    
    async def consume(self, callback: Callable[[Message], Any]):
        """
        Start consuming messages
        
        Args:
            callback: Function to call for each message. Can be async or sync.
        """
        self.running = True
        
        # Start auto-commit task if enabled
        if self.auto_commit:
            commit_task = asyncio.create_task(self._auto_commit_loop())
            self.tasks.add(commit_task)
        
        logger.info(f"Consumer {self.consumer_id} started consuming from '{self.topic}'")
        
        try:
            while self.running:
                # Receive message from broker
                message = await Message.from_reader(self.reader)
                
                if message is None:
                    logger.warning("Connection closed by broker")
                    break
                
                # Process message
                try:
                    # Track offset
                    if message.partition is not None and message.offset is not None:
                        self.consumed_offsets[message.partition] = message.offset
                    
                    # Call user callback
                    if asyncio.iscoroutinefunction(callback):
                        await callback(message)
                    else:
                        callback(message)
                
                except Exception as e:
                    logger.error(f"Error in callback: {e}")
        
        except Exception as e:
            logger.error(f"Error consuming messages: {e}")
        
        finally:
            self.running = False
            
            # Cancel background tasks
            for task in self.tasks:
                task.cancel()
            
            # Commit final offsets
            if self.consumed_offsets:
                await self.commit()
    
    async def commit(self):
        """Manually commit current offsets"""
        if not self.consumed_offsets:
            return
        
        # Commit each partition offset
        for partition, offset in self.consumed_offsets.items():
            # Only commit if offset has advanced
            if partition not in self.committed_offsets or offset > self.committed_offsets[partition]:
                commit_msg = Message(
                    type=MessageType.COMMIT_OFFSET,
                    topic=self.topic,
                    partition=partition,
                    offset=offset,
                    consumer_id=self.consumer_id
                )
                
                try:
                    self.writer.write(commit_msg.to_bytes())
                    await self.writer.drain()
                    
                    # Wait for ack
                    ack = await asyncio.wait_for(
                        Message.from_reader(self.reader),
                        timeout=2.0
                    )
                    
                    if ack and ack.type == MessageType.ACK:
                        self.committed_offsets[partition] = offset
                        logger.debug(f"Committed offset {offset} for partition {partition}")
                
                except asyncio.TimeoutError:
                    logger.warning(f"Timeout committing offset for partition {partition}")
                except Exception as e:
                    logger.error(f"Error committing offset: {e}")
    
    async def _auto_commit_loop(self):
        """Background task for auto-committing offsets"""
        while self.running:
            await asyncio.sleep(self.auto_commit_interval)
            
            if self.consumed_offsets:
                await self.commit()
    
    async def close(self):
        """Close connection to broker"""
        self.running = False
        
        # Final commit
        if self.consumed_offsets:
            await self.commit()
        
        # Close connection
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()
        
        self.connected = False
        logger.info(f"Consumer {self.consumer_id} disconnected")


async def interactive_mode(
    topic: str,
    broker_host: str = "broker-1",
    consumer_id: Optional[str] = None,
    from_beginning: bool = False
):
    """Interactive consumer mode that prints messages"""
    
    def print_message(message: Message):
        """Callback to print messages"""
        if message.value:
            import json
            print(f"\n[{message.topic}/{message.partition}@{message.offset}]")
            print(json.dumps(message.value, indent=2))
        else:
            print(f"\n[{message.topic}] {message}")
    
    consumer = ConsumerClient(topic, consumer_id, broker_host)
    await consumer.connect()
    
    success = await consumer.subscribe(from_beginning)
    if not success:
        print(f"Failed to subscribe to topic '{topic}'")
        return
    
    print(f"\n=== Consumer for topic '{topic}' ===")
    print(f"Consumer ID: {consumer.consumer_id}")
    print(f"From beginning: {from_beginning}")
    print("Waiting for messages... (Press Ctrl+C to stop)\n")
    
    try:
        await consumer.consume(print_message)
    
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    
    finally:
        await consumer.close()


async def main():
    """Main entry point"""
    import os
    
    # Get topic from arguments or environment
    topic = os.getenv('TOPIC', 'default')
    broker_host = os.getenv('BROKER_HOST', 'broker-1')
    consumer_id = os.getenv('CONSUMER_ID')
    
    from_beginning = False
    
    if len(sys.argv) > 1:
        topic = sys.argv[1]
    
    # Check for flags
    if '--from-beginning' in sys.argv:
        from_beginning = True
    
    if '--consumer-id' in sys.argv:
        idx = sys.argv.index('--consumer-id')
        if len(sys.argv) > idx + 1:
            consumer_id = sys.argv[idx + 1]
    
    await interactive_mode(topic, broker_host, consumer_id, from_beginning)


if __name__ == "__main__":
    asyncio.run(main())
