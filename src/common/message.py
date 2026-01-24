"""Message models and serialization for YetAnotherKafka"""
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any
from datetime import datetime
from enum import Enum


class MessageType(str, Enum):
    """Message type enumeration"""
    PRODUCE = "PRODUCE"
    CONSUME = "CONSUME"
    FETCH_OFFSET = "FETCH_OFFSET"
    COMMIT_OFFSET = "COMMIT_OFFSET"
    ACK = "ACK"
    SUBSCRIBE = "SUBSCRIBE"
    HEARTBEAT = "HEARTBEAT"
    METADATA = "METADATA"
    REPLICATE = "REPLICATE"
    LEADER_ELECTION = "LEADER_ELECTION"


class Message(BaseModel):
    """
    Standard message format for YetAnotherKafka
    
    All communication uses JSON-serialized Message objects
    """
    type: MessageType
    topic: str
    partition: Optional[int] = None
    timestamp: float = Field(default_factory=lambda: datetime.now().timestamp())
    key: Optional[str] = None
    value: Optional[Dict[str, Any]] = None
    offset: Optional[int] = None
    headers: Dict[str, str] = Field(default_factory=dict)
    
    # Metadata fields
    producer_id: Optional[str] = None
    consumer_id: Optional[str] = None
    broker_id: Optional[int] = None
    
    def to_json(self) -> str:
        """Serialize to JSON string"""
        return self.model_dump_json()
    
    @classmethod
    def from_json(cls, json_str: str) -> 'Message':
        """Deserialize from JSON string"""
        return cls.model_validate_json(json_str)
    
    def to_bytes(self) -> bytes:
        """Convert to bytes for network transmission"""
        json_str = self.to_json()
        # Prefix with length (4 bytes) for framing
        length = len(json_str.encode())
        return length.to_bytes(4, byteorder='big') + json_str.encode()
    
    @classmethod
    async def from_reader(cls, reader) -> Optional['Message']:
        """
        Read a message from an async stream reader
        
        Returns None if connection closed
        """
        # Read length prefix (4 bytes)
        length_bytes = await reader.read(4)
        if not length_bytes or len(length_bytes) < 4:
            return None
        
        length = int.from_bytes(length_bytes, byteorder='big')
        
        # Read the actual message
        message_bytes = await reader.read(length)
        if not message_bytes or len(message_bytes) < length:
            return None
        
        return cls.from_json(message_bytes.decode())


class OffsetCommitRequest(BaseModel):
    """Request to commit consumer offset"""
    consumer_id: str
    topic: str
    partition: int
    offset: int


class OffsetFetchRequest(BaseModel):
    """Request to fetch consumer offset"""
    consumer_id: str
    topic: str
    partition: Optional[int] = None  # None means all partitions


class OffsetFetchResponse(BaseModel):
    """Response with consumer offsets"""
    consumer_id: str
    topic: str
    offsets: Dict[int, int]  # partition -> offset


class TopicMetadata(BaseModel):
    """Metadata about a topic"""
    name: str
    partitions: int
    replication_factor: int
    leader_brokers: Dict[int, int]  # partition -> broker_id


class BrokerMetadata(BaseModel):
    """Metadata about a broker"""
    broker_id: int
    host: str
    port: int
    is_leader: bool
    topics: list[str]
