"""
Container Orchestrator for dynamic producer/consumer management

Manages Docker containers for producers and consumers using Docker API
"""
import docker
import logging
import asyncio
from typing import Dict, List, Optional
from dataclasses import dataclass
from datetime import datetime
from src.common.config import config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class ContainerInfo:
    """Information about a running container"""
    container_id: str
    short_id: str
    type: str  # 'producer' or 'consumer'
    topic: str
    consumer_id: Optional[str]
    status: str
    created_at: datetime


class ContainerOrchestrator:
    """
    Orchestrates Docker containers for producers and consumers
    
    Features:
    - Dynamic container creation
    - Ephemeral containers (auto-remove on exit)
    - Container lifecycle management
    - Status tracking
    """
    
    def __init__(self):
        # Load configuration
        config.load()
        
        # Docker client
        try:
            self.docker_client = docker.from_env()
            self.docker_client.ping()
            logger.info("Connected to Docker daemon")
        except Exception as e:
            logger.error(f"Failed to connect to Docker: {e}")
            raise
        
        # Container tracking: container_id -> ContainerInfo
        self.containers: Dict[str, ContainerInfo] = {}
        
        # Configuration
        self.network_name = config.get('orchestrator.container_network', 'yak_network')
        
        # Ensure network exists
        self._ensure_network()
    
    def _ensure_network(self):
        """Ensure the Docker network exists"""
        try:
            self.docker_client.networks.get(self.network_name)
            logger.info(f"Using existing network: {self.network_name}")
        except docker.errors.NotFound:
            logger.info(f"Creating network: {self.network_name}")
            self.docker_client.networks.create(
                self.network_name,
                driver="bridge"
            )
    
    async def create_producer(
        self,
        topic: str,
        interactive: bool = True,
        broker_host: str = "broker-1"
    ) -> ContainerInfo:
        """
        Create a producer container
        
        Args:
            topic: Topic to produce to
            interactive: If True, attach stdin/stdout
            broker_host: Broker hostname to connect to
        
        Returns:
            ContainerInfo for the created container
        """
        container_name = f"producer_{topic}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        logger.info(f"Creating producer container for topic '{topic}'")
        
        try:
            container = self.docker_client.containers.run(
                image="yak_producer:latest",
                name=container_name,
                environment={
                    "TOPIC": topic,
                    "BROKER_HOST": broker_host
                },
                network=self.network_name,
                detach=True,
                remove=True,  # Auto-remove when stopped
                stdin_open=interactive,
                tty=interactive
            )
            
            # Track container
            container_info = ContainerInfo(
                container_id=container.id,
                short_id=container.short_id,
                type="producer",
                topic=topic,
                consumer_id=None,
                status=container.status,
                created_at=datetime.now()
            )
            
            self.containers[container.id] = container_info
            
            logger.info(f"Created producer container: {container.short_id}")
            return container_info
        
        except Exception as e:
            logger.error(f"Failed to create producer container: {e}")
            raise
    
    async def create_consumer(
        self,
        topic: str,
        consumer_id: Optional[str] = None,
        from_beginning: bool = False,
        broker_host: str = "broker-1"
    ) -> ContainerInfo:
        """
        Create a consumer container
        
        Args:
            topic: Topic to consume from
            consumer_id: Optional consumer ID (generated if not provided)
            from_beginning: If True, consume from beginning
            broker_host: Broker hostname to connect to
        
        Returns:
            ContainerInfo for the created container
        """
        container_name = f"consumer_{topic}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        logger.info(f"Creating consumer container for topic '{topic}'")
        
        # Build command
        command = [topic]
        if from_beginning:
            command.append("--from-beginning")
        if consumer_id:
            command.extend(["--consumer-id", consumer_id])
        
        try:
            env = {
                "TOPIC": topic,
                "BROKER_HOST": broker_host
            }
            if consumer_id:
                env["CONSUMER_ID"] = consumer_id
            
            container = self.docker_client.containers.run(
                image="yak_consumer:latest",
                name=container_name,
                environment=env,
                command=command if command else None,
                network=self.network_name,
                detach=True,
                remove=True,  # Auto-remove when stopped
                stdin_open=True,
                tty=True
            )
            
            # Track container
            container_info = ContainerInfo(
                container_id=container.id,
                short_id=container.short_id,
                type="consumer",
                topic=topic,
                consumer_id=consumer_id,
                status=container.status,
                created_at=datetime.now()
            )
            
            self.containers[container.id] = container_info
            
            logger.info(f"Created consumer container: {container.short_id}")
            return container_info
        
        except Exception as e:
            logger.error(f"Failed to create consumer container: {e}")
            raise
    
    async def stop_container(self, container_id: str) -> bool:
        """
        Stop a container
        
        Args:
            container_id: Full or short container ID
        
        Returns:
            True if successfully stopped
        """
        try:
            # Find container (match full or short ID)
            container = None
            for cid, info in self.containers.items():
                if cid == container_id or info.short_id == container_id:
                    container = self.docker_client.containers.get(cid)
                    break
            
            if not container:
                # Try to get from Docker directly
                container = self.docker_client.containers.get(container_id)
            
            if container:
                logger.info(f"Stopping container {container.short_id}")
                container.stop(timeout=5)
                
                # Remove from tracking
                if container.id in self.containers:
                    del self.containers[container.id]
                
                return True
            else:
                logger.warning(f"Container not found: {container_id}")
                return False
        
        except Exception as e:
            logger.error(f"Error stopping container: {e}")
            return False
    
    async def get_container_logs(self, container_id: str, tail: int = 100) -> str:
        """Get logs from a container"""
        try:
            container = self.docker_client.containers.get(container_id)
            logs = container.logs(tail=tail).decode('utf-8')
            return logs
        except Exception as e:
            logger.error(f"Error getting logs: {e}")
            return f"Error: {e}"
    
    async def list_containers(self) -> List[Dict]:
        """
        List all active producer/consumer containers
        
        Returns:
            List of container information dicts
        """
        # Refresh container statuses
        await self._refresh_container_status()
        
        result = []
        for container_id, info in self.containers.items():
            result.append({
                "container_id": info.short_id,
                "full_id": info.container_id,
                "type": info.type,
                "topic": info.topic,
                "consumer_id": info.consumer_id,
                "status": info.status,
                "created_at": info.created_at.isoformat()
            })
        
        return result
    
    async def get_topics(self) -> List[Dict]:
        """
        Get list of topics from broker metadata
        
        This would query the broker for topic information
        For now, return topics from active containers
        """
        topics = {}
        
        for info in self.containers.values():
            if info.topic not in topics:
                topics[info.topic] = {
                    "name": info.topic,
                    "producers": 0,
                    "consumers": 0
                }
            
            if info.type == "producer":
                topics[info.topic]["producers"] += 1
            else:
                topics[info.topic]["consumers"] += 1
        
        return list(topics.values())
    
    async def _refresh_container_status(self):
        """Refresh status of tracked containers"""
        to_remove = []
        
        for container_id, info in self.containers.items():
            try:
                container = self.docker_client.containers.get(container_id)
                info.status = container.status
                
                # Remove if exited
                if info.status in ['exited', 'dead']:
                    to_remove.append(container_id)
            
            except docker.errors.NotFound:
                # Container no longer exists
                to_remove.append(container_id)
            except Exception as e:
                logger.error(f"Error refreshing container {info.short_id}: {e}")
        
        # Clean up
        for container_id in to_remove:
            del self.containers[container_id]
    
    async def cleanup_all(self):
        """Stop all managed containers"""
        logger.info("Cleaning up all containers")
        
        for container_id in list(self.containers.keys()):
            await self.stop_container(container_id)
    
    def get_stats(self) -> Dict:
        """Get orchestrator statistics"""
        producers = sum(1 for info in self.containers.values() if info.type == "producer")
        consumers = sum(1 for info in self.containers.values() if info.type == "consumer")
        
        return {
            "total_containers": len(self.containers),
            "producers": producers,
            "consumers": consumers,
            "topics": len(set(info.topic for info in self.containers.values()))
        }
