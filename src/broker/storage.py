"""Storage management for broker - handles partition data and offsets"""
import asyncio
import aiofiles
import json
import os
from pathlib import Path
from typing import Dict, List, Optional
from datetime import datetime


class PartitionStorage:
    """
    Manages storage for a single partition
    
    Each partition has:
    - messages.log: Append-only log of messages
    - offset_index.json: Maps offsets to file positions
    """
    
    def __init__(self, topic: str, partition_id: int, data_dir: str):
        self.topic = topic
        self.partition_id = partition_id
        self.data_dir = Path(data_dir)
        
        # Create partition directory
        self.partition_dir = self.data_dir / topic / f"partition_{partition_id}"
        self.partition_dir.mkdir(parents=True, exist_ok=True)
        
        self.log_file = self.partition_dir / "messages.log"
        self.index_file = self.partition_dir / "offset_index.json"
        
        # In-memory offset index: offset -> (file_position, message_size)
        self.offset_index: Dict[int, tuple] = {}
        self.current_offset = 0
        
        # Lock for thread-safe writes
        self.write_lock = asyncio.Lock()
        
        # Load existing index
        asyncio.create_task(self._load_index())
    
    async def _load_index(self):
        """Load offset index from disk"""
        if self.index_file.exists():
            async with aiofiles.open(self.index_file, 'r') as f:
                content = await f.read()
                data = json.loads(content)
                # Convert string keys back to int
                self.offset_index = {int(k): tuple(v) for k, v in data.items()}
                if self.offset_index:
                    self.current_offset = max(self.offset_index.keys()) + 1
    
    async def _save_index(self):
        """Save offset index to disk"""
        async with aiofiles.open(self.index_file, 'w') as f:
            # Convert tuple values to lists for JSON serialization
            data = {k: list(v) for k, v in self.offset_index.items()}
            await f.write(json.dumps(data, indent=2))
    
    async def append(self, message_json: str) -> int:
        """
        Append a message to the partition log
        
        Returns: offset of the appended message
        """
        async with self.write_lock:
            # Get current file position
            if self.log_file.exists():
                file_position = self.log_file.stat().st_size
            else:
                file_position = 0
            
            # Append message with newline
            message_line = message_json + '\n'
            message_bytes = message_line.encode()
            
            async with aiofiles.open(self.log_file, 'ab') as f:
                await f.write(message_bytes)
            
            # Update offset index
            offset = self.current_offset
            self.offset_index[offset] = (file_position, len(message_bytes))
            self.current_offset += 1
            
            # Periodically save index (every 10 messages)
            if offset % 10 == 0:
                await self._save_index()
            
            return offset
    
    async def read(self, offset: int) -> Optional[str]:
        """Read a single message at the given offset"""
        if offset not in self.offset_index:
            return None
        
        file_position, message_size = self.offset_index[offset]
        
        async with aiofiles.open(self.log_file, 'rb') as f:
            await f.seek(file_position)
            message_bytes = await f.read(message_size)
            return message_bytes.decode().strip()
    
    async def read_range(self, start_offset: int, max_messages: int = 100) -> List[tuple]:
        """
        Read a range of messages starting from start_offset
        
        Returns: List of (offset, message_json) tuples
        """
        messages = []
        offset = start_offset
        
        while len(messages) < max_messages and offset in self.offset_index:
            message = await self.read(offset)
            if message:
                messages.append((offset, message))
            offset += 1
        
        return messages
    
    async def get_latest_offset(self) -> int:
        """Get the next offset to be written"""
        return self.current_offset
    
    async def get_earliest_offset(self) -> int:
        """Get the earliest available offset"""
        if not self.offset_index:
            return 0
        return min(self.offset_index.keys())


class TopicStorage:
    """Manages all partitions for a topic"""
    
    def __init__(self, topic: str, num_partitions: int, data_dir: str):
        self.topic = topic
        self.num_partitions = num_partitions
        self.data_dir = data_dir
        
        # Create partition storages
        self.partitions: Dict[int, PartitionStorage] = {}
        for partition_id in range(num_partitions):
            self.partitions[partition_id] = PartitionStorage(
                topic, partition_id, data_dir
            )
    
    def get_partition(self, partition_id: int) -> Optional[PartitionStorage]:
        """Get storage for a specific partition"""
        return self.partitions.get(partition_id)
    
    async def get_all_offsets(self) -> Dict[int, int]:
        """Get latest offset for all partitions"""
        offsets = {}
        for partition_id, storage in self.partitions.items():
            offsets[partition_id] = await storage.get_latest_offset()
        return offsets


class OffsetManager:
    """Manages consumer offset commits"""
    
    def __init__(self, offset_dir: str):
        self.offset_dir = Path(offset_dir)
        self.offset_dir.mkdir(parents=True, exist_ok=True)
        
        # In-memory offset store: consumer_id -> topic -> partition -> offset
        self.offsets: Dict[str, Dict[str, Dict[int, int]]] = {}
        
        # Lock for thread-safe operations
        self.lock = asyncio.Lock()
        
        # Load existing offsets
        asyncio.create_task(self._load_offsets())
    
    async def _load_offsets(self):
        """Load all consumer offsets from disk"""
        offset_file = self.offset_dir / "consumer_offsets.json"
        if offset_file.exists():
            async with aiofiles.open(offset_file, 'r') as f:
                content = await f.read()
                data = json.loads(content)
                
                # Convert partition keys from str to int
                self.offsets = {}
                for consumer_id, topics in data.items():
                    self.offsets[consumer_id] = {}
                    for topic, partitions in topics.items():
                        self.offsets[consumer_id][topic] = {
                            int(p): o for p, o in partitions.items()
                        }
    
    async def _save_offsets(self):
        """Save all consumer offsets to disk"""
        offset_file = self.offset_dir / "consumer_offsets.json"
        async with aiofiles.open(offset_file, 'w') as f:
            await f.write(json.dumps(self.offsets, indent=2))
    
    async def commit(self, consumer_id: str, topic: str, partition: int, offset: int):
        """Commit an offset for a consumer"""
        async with self.lock:
            if consumer_id not in self.offsets:
                self.offsets[consumer_id] = {}
            if topic not in self.offsets[consumer_id]:
                self.offsets[consumer_id][topic] = {}
            
            self.offsets[consumer_id][topic][partition] = offset
            await self._save_offsets()
    
    async def fetch(self, consumer_id: str, topic: str, partition: Optional[int] = None) -> Dict[int, int]:
        """
        Fetch committed offsets for a consumer
        
        If partition is None, returns all partitions
        """
        async with self.lock:
            if consumer_id not in self.offsets:
                return {}
            if topic not in self.offsets[consumer_id]:
                return {}
            
            if partition is not None:
                offset = self.offsets[consumer_id][topic].get(partition, 0)
                return {partition: offset}
            else:
                return self.offsets[consumer_id][topic].copy()
