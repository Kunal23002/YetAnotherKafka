"""
Async Producer Client with JSON serialization

Sends messages to broker topics with partitioning support
"""
import asyncio
import logging
import sys
import uuid
from typing import Optional, Dict, Any
from src.common.config import config
from src.common.message import Message, MessageType

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ProducerClient:
    """
    Async producer client for sending messages to topics
    """
    
    def __init__(self, topic: str, broker_host: str = "broker-1", broker_port: int = 4200):
        self.topic = topic
        self.broker_host = broker_host
        self.broker_port = broker_port
        
        # Unique producer ID
        self.producer_id = str(uuid.uuid4())[:8]
        
        # Connection
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.connected = False
    
    async def connect(self):
        """Connect to broker"""
        try:
            logger.info(f"Connecting to broker at {self.broker_host}:{self.broker_port}")
            self.reader, self.writer = await asyncio.open_connection(
                self.broker_host,
                self.broker_port
            )
            self.connected = True
            logger.info(f"Producer {self.producer_id} connected to broker")
        
        except Exception as e:
            logger.error(f"Failed to connect to broker: {e}")
            raise
    
    async def send(self, value: Dict[str, Any], key: Optional[str] = None) -> bool:
        """
        Send a message to the topic
        
        Args:
            value: Message value (will be JSON serialized)
            key: Optional message key for partitioning
        
        Returns:
            True if message was successfully sent and acknowledged
        """
        if not self.connected:
            await self.connect()
        
        # Create message
        message = Message(
            type=MessageType.PRODUCE,
            topic=self.topic,
            key=key,
            value=value,
            producer_id=self.producer_id
        )
        
        try:
            # Send message
            self.writer.write(message.to_bytes())
            await self.writer.drain()
            
            # Wait for acknowledgment
            ack = await Message.from_reader(self.reader)
            
            if ack and ack.type == MessageType.ACK:
                if ack.value and ack.value.get('success'):
                    offset = ack.value.get('offset')
                    partition = ack.partition
                    logger.info(f"Message sent to {self.topic}/{partition} at offset {offset}")
                    return True
                else:
                    error = ack.value.get('error') if ack.value else 'Unknown error'
                    logger.error(f"Failed to send message: {error}")
                    return False
            else:
                logger.error("No acknowledgment received")
                return False
        
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            self.connected = False
            return False
    
    async def send_batch(self, messages: list) -> int:
        """
        Send a batch of messages
        
        Args:
            messages: List of (value, key) tuples
        
        Returns:
            Number of successfully sent messages
        """
        success_count = 0
        
        for value, key in messages:
            if await self.send(value, key):
                success_count += 1
        
        return success_count
    
    async def close(self):
        """Close connection to broker"""
        if self.writer:
            self.writer.close()
            await self.writer.wait_closed()
        
        self.connected = False
        logger.info(f"Producer {self.producer_id} disconnected")


async def interactive_mode(topic: str, broker_host: str = "broker-1"):
    """Interactive producer mode for user input"""
    producer = ProducerClient(topic, broker_host)
    await producer.connect()
    
    print(f"\n=== Producer for topic '{topic}' ===")
    print("Enter messages (JSON format or plain text)")
    print("Type 'quit' or 'exit' to stop\n")
    
    try:
        while True:
            # Get input from user
            user_input = input("Enter message: ")
            
            if user_input.lower() in ['quit', 'exit']:
                break
            
            if not user_input.strip():
                continue
            
            # Try to parse as JSON, otherwise treat as plain text
            try:
                import json
                value = json.loads(user_input)
            except:
                value = {"message": user_input}
            
            # Optional key for partitioning
            key_input = input("Enter key (optional, press Enter to skip): ")
            key = key_input.strip() if key_input.strip() else None
            
            # Send message
            await producer.send(value, key)
    
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    
    finally:
        await producer.close()


async def batch_mode(topic: str, messages_file: str, broker_host: str = "broker-1"):
    """Batch mode: send messages from a file"""
    import json
    
    producer = ProducerClient(topic, broker_host)
    await producer.connect()
    
    print(f"Sending messages from {messages_file} to topic '{topic}'")
    
    try:
        with open(messages_file, 'r') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                
                try:
                    # Parse JSON line
                    data = json.loads(line)
                    value = data.get('value', data)
                    key = data.get('key')
                    
                    success = await producer.send(value, key)
                    if success:
                        print(f"Line {line_num}: Sent")
                    else:
                        print(f"Line {line_num}: Failed")
                
                except Exception as e:
                    print(f"Line {line_num}: Error - {e}")
    
    finally:
        await producer.close()


async def main():
    """Main entry point"""
    import os
    
    # Get topic from arguments or environment
    topic = os.getenv('TOPIC', 'default')
    broker_host = os.getenv('BROKER_HOST', 'broker-1')
    
    if len(sys.argv) > 1:
        topic = sys.argv[1]
    
    # Check for batch mode
    if len(sys.argv) > 2 and sys.argv[2] == '--file':
        if len(sys.argv) > 3:
            await batch_mode(topic, sys.argv[3], broker_host)
        else:
            print("Error: --file option requires a filename")
            sys.exit(1)
    else:
        await interactive_mode(topic, broker_host)


if __name__ == "__main__":
    asyncio.run(main())
