"""Protocol constants and utilities for YetAnotherKafka"""
from enum import IntEnum


class Protocol:
    """Protocol constants"""
    
    # Default ports
    ZOOKEEPER_PORT = 6969
    BROKER_BASE_PORT = 4200
    ORCHESTRATOR_API_PORT = 8000
    ORCHESTRATOR_UI_PORT = 8080
    
    # Protocol version
    VERSION = "2.0"
    
    # Timeouts (seconds)
    CONNECTION_TIMEOUT = 10
    READ_TIMEOUT = 30
    WRITE_TIMEOUT = 10
    HEARTBEAT_INTERVAL = 2
    
    # Message limits
    MAX_MESSAGE_SIZE = 1_000_000  # 1MB
    MAX_BATCH_SIZE = 1000
    
    # Replication
    MIN_IN_SYNC_REPLICAS = 2
    
    # Partition
    DEFAULT_PARTITIONS = 3


class ErrorCode(IntEnum):
    """Error codes for protocol errors"""
    SUCCESS = 0
    UNKNOWN_ERROR = 1
    TOPIC_NOT_FOUND = 2
    PARTITION_NOT_FOUND = 3
    INVALID_MESSAGE = 4
    OFFSET_OUT_OF_RANGE = 5
    BROKER_NOT_AVAILABLE = 6
    NETWORK_ERROR = 7
    TIMEOUT_ERROR = 8
    REPLICATION_ERROR = 9
    LEADER_NOT_AVAILABLE = 10


class ProtocolError(Exception):
    """Base exception for protocol errors"""
    
    def __init__(self, code: ErrorCode, message: str):
        self.code = code
        self.message = message
        super().__init__(f"[{code.name}] {message}")


def calculate_partition(key: str, num_partitions: int) -> int:
    """
    Calculate partition for a message key
    
    Uses hash-based distribution for even partition spread
    """
    if key is None:
        return 0  # Default partition if no key
    
    return hash(key) % num_partitions
