"""Partition management for distributed topics"""
import asyncio
from typing import Dict, List, Optional, Set
from dataclasses import dataclass
from src.common.protocol import calculate_partition
from src.broker.storage import TopicStorage


@dataclass
class PartitionInfo:
    """Information about a partition"""
    topic: str
    partition_id: int
    leader_broker_id: int
    replica_broker_ids: List[int]
    isr: Set[int]  # In-Sync Replicas


class PartitionManager:
    """
    Manages partition assignment and leadership
    
    Responsibilities:
    - Assign partitions to brokers
    - Track partition leaders and replicas
    - Handle partition rebalancing
    """
    
    def __init__(self, broker_id: int, num_brokers: int, replication_factor: int):
        self.broker_id = broker_id
        self.num_brokers = num_brokers
        self.replication_factor = min(replication_factor, num_brokers)
        
        # topic -> partition_id -> PartitionInfo
        self.partitions: Dict[str, Dict[int, PartitionInfo]] = {}
        
        # Topics this broker is responsible for (as leader or replica)
        self.local_partitions: Dict[str, Set[int]] = {}
        
        # Storage for topics
        self.topic_storage: Dict[str, TopicStorage] = {}
    
    def create_topic(self, topic: str, num_partitions: int, data_dir: str):
        """
        Create a new topic with partitions
        
        Assigns partitions to brokers in round-robin fashion
        """
        if topic in self.partitions:
            return  # Topic already exists
        
        self.partitions[topic] = {}
        
        # Assign partitions to brokers
        for partition_id in range(num_partitions):
            # Leader assignment (round-robin)
            leader_broker_id = partition_id % self.num_brokers
            
            # Replica assignment
            replica_broker_ids = []
            for i in range(1, self.replication_factor):
                replica_broker_id = (partition_id + i) % self.num_brokers
                if replica_broker_id != leader_broker_id:
                    replica_broker_ids.append(replica_broker_id)
            
            # Create partition info
            partition_info = PartitionInfo(
                topic=topic,
                partition_id=partition_id,
                leader_broker_id=leader_broker_id,
                replica_broker_ids=replica_broker_ids,
                isr={leader_broker_id, *replica_broker_ids}
            )
            
            self.partitions[topic][partition_id] = partition_info
            
            # Track local partitions (where this broker is leader or replica)
            if leader_broker_id == self.broker_id or self.broker_id in replica_broker_ids:
                if topic not in self.local_partitions:
                    self.local_partitions[topic] = set()
                self.local_partitions[topic].add(partition_id)
        
        # Create storage for this topic
        self.topic_storage[topic] = TopicStorage(topic, num_partitions, data_dir)
    
    def get_partition_for_key(self, topic: str, key: Optional[str]) -> int:
        """Determine which partition a message should go to"""
        if topic not in self.partitions:
            return 0
        
        num_partitions = len(self.partitions[topic])
        
        if key is None:
            # Round-robin if no key
            return 0
        
        return calculate_partition(key, num_partitions)
    
    def get_leader(self, topic: str, partition_id: int) -> Optional[int]:
        """Get the leader broker ID for a partition"""
        if topic not in self.partitions:
            return None
        if partition_id not in self.partitions[topic]:
            return None
        
        return self.partitions[topic][partition_id].leader_broker_id
    
    def is_leader(self, topic: str, partition_id: int) -> bool:
        """Check if this broker is the leader for a partition"""
        leader = self.get_leader(topic, partition_id)
        return leader == self.broker_id
    
    def is_replica(self, topic: str, partition_id: int) -> bool:
        """Check if this broker is a replica for a partition"""
        if topic not in self.partitions:
            return False
        if partition_id not in self.partitions[topic]:
            return False
        
        partition_info = self.partitions[topic][partition_id]
        return self.broker_id in partition_info.replica_broker_ids
    
    def get_replicas(self, topic: str, partition_id: int) -> List[int]:
        """Get all replica broker IDs for a partition"""
        if topic not in self.partitions:
            return []
        if partition_id not in self.partitions[topic]:
            return []
        
        return self.partitions[topic][partition_id].replica_broker_ids
    
    def get_isr(self, topic: str, partition_id: int) -> Set[int]:
        """Get In-Sync Replicas for a partition"""
        if topic not in self.partitions:
            return set()
        if partition_id not in self.partitions[topic]:
            return set()
        
        return self.partitions[topic][partition_id].isr
    
    def update_isr(self, topic: str, partition_id: int, isr: Set[int]):
        """Update In-Sync Replicas for a partition"""
        if topic in self.partitions and partition_id in self.partitions[topic]:
            self.partitions[topic][partition_id].isr = isr
    
    def promote_replica_to_leader(self, topic: str, partition_id: int, new_leader_id: int):
        """Promote a replica to leader (for failover)"""
        if topic not in self.partitions:
            return
        if partition_id not in self.partitions[topic]:
            return
        
        partition_info = self.partitions[topic][partition_id]
        
        # Ensure new leader is in ISR
        if new_leader_id not in partition_info.isr:
            return
        
        # Update leadership
        old_leader = partition_info.leader_broker_id
        partition_info.leader_broker_id = new_leader_id
        
        # Update replicas
        if old_leader in partition_info.replica_broker_ids:
            partition_info.replica_broker_ids.remove(old_leader)
        if new_leader_id in partition_info.replica_broker_ids:
            partition_info.replica_broker_ids.remove(new_leader_id)
        partition_info.replica_broker_ids.append(old_leader)
    
    def get_all_topics(self) -> List[str]:
        """Get list of all topics"""
        return list(self.partitions.keys())
    
    def get_topic_partitions(self, topic: str) -> int:
        """Get number of partitions for a topic"""
        if topic not in self.partitions:
            return 0
        return len(self.partitions[topic])
    
    def get_storage(self, topic: str) -> Optional[TopicStorage]:
        """Get storage for a topic"""
        return self.topic_storage.get(topic)
