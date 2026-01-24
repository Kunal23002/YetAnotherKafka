"""
Async Zookeeper Server for Leader Election and Coordination

Simplified Zookeeper implementation that handles:
- Broker heartbeats
- Leader election
- Cluster coordination
"""
import asyncio
import logging
import time
from typing import Dict, Optional, Set
from dataclasses import dataclass
from src.common.config import config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class BrokerInfo:
    """Information about a broker"""
    broker_id: int
    last_heartbeat: float
    is_leader: bool


class ZookeeperServer:
    """
    Simplified Zookeeper for broker coordination
    
    Responsibilities:
    - Track broker heartbeats
    - Elect leader broker
    - Detect failed brokers
    """
    
    def __init__(self):
        # Load configuration
        config.load()
        
        self.host = "0.0.0.0"
        self.port = config.get('zookeeper.port', 6969)
        self.heartbeat_interval = config.get('zookeeper.heartbeat_interval', 2)
        self.election_timeout = config.get('zookeeper.election_timeout', 5)
        
        # Broker registry: broker_id -> BrokerInfo
        self.brokers: Dict[int, BrokerInfo] = {}
        
        # Current leader broker ID
        self.leader_broker_id: Optional[int] = None
        
        # Lock for thread-safe operations
        self.lock = asyncio.Lock()
        
        # Server state
        self.server = None
        self.running = False
    
    async def start(self):
        """Start the Zookeeper server"""
        logger.info(f"Starting Zookeeper on {self.host}:{self.port}")
        
        # Start server
        self.server = await asyncio.start_server(
            self.handle_broker,
            self.host,
            self.port
        )
        
        self.running = True
        
        # Start background tasks
        asyncio.create_task(self.monitor_brokers())
        
        logger.info(f"Zookeeper ready and listening on port {self.port}")
        
        async with self.server:
            await self.server.serve_forever()
    
    async def handle_broker(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle a broker connection"""
        addr = writer.get_extra_info('peername')
        
        try:
            while True:
                # Read message from broker
                data = await reader.read(1024)
                if not data:
                    break
                
                message = data.decode().strip()
                response = await self.process_message(message)
                
                # Send response
                writer.write(response.encode())
                await writer.drain()
        
        except Exception as e:
            logger.error(f"Error handling broker {addr}: {e}")
        
        finally:
            writer.close()
            await writer.wait_closed()
    
    async def process_message(self, message: str) -> str:
        """
        Process messages from brokers
        
        Message format:
        - "hb:<broker_id>" - Heartbeat from broker
        - "status:<broker_id>" - Request leadership status
        """
        parts = message.split(':', 1)
        
        if len(parts) < 2:
            return "ERROR:Invalid message format"
        
        command, payload = parts
        
        if command == "hb":
            # Heartbeat message
            try:
                broker_id = int(payload)
                return await self.handle_heartbeat(broker_id)
            except ValueError:
                return "ERROR:Invalid broker ID"
        
        elif command == "status":
            # Status request
            try:
                broker_id = int(payload)
                return await self.handle_status_request(broker_id)
            except ValueError:
                return "ERROR:Invalid broker ID"
        
        else:
            return "ERROR:Unknown command"
    
    async def handle_heartbeat(self, broker_id: int) -> str:
        """
        Handle heartbeat from a broker
        
        Returns leadership status: "leader" or "follower"
        """
        async with self.lock:
            current_time = time.time()
            
            # Register or update broker
            if broker_id not in self.brokers:
                logger.info(f"Registering new broker {broker_id}")
                self.brokers[broker_id] = BrokerInfo(
                    broker_id=broker_id,
                    last_heartbeat=current_time,
                    is_leader=False
                )
            else:
                self.brokers[broker_id].last_heartbeat = current_time
            
            # Check leader election
            await self._check_leader_election()
            
            # Return leadership status
            if self.leader_broker_id == broker_id:
                return "leader"
            else:
                return "follower"
    
    async def handle_status_request(self, broker_id: int) -> str:
        """Handle status request from broker"""
        async with self.lock:
            if broker_id not in self.brokers:
                return "ERROR:Broker not registered"
            
            if self.leader_broker_id == broker_id:
                return "leader"
            else:
                return f"follower:{self.leader_broker_id}"
    
    async def _check_leader_election(self):
        """
        Check and perform leader election if needed
        
        Leader election strategy:
        1. If no leader, elect the broker with lowest ID
        2. If current leader is dead, elect new leader
        """
        current_time = time.time()
        
        # Check if current leader is still alive
        if self.leader_broker_id is not None:
            leader_info = self.brokers.get(self.leader_broker_id)
            if leader_info:
                time_since_heartbeat = current_time - leader_info.last_heartbeat
                if time_since_heartbeat > self.election_timeout:
                    # Leader is dead, trigger re-election
                    logger.warning(f"Leader broker {self.leader_broker_id} is dead, triggering re-election")
                    self.leader_broker_id = None
                    leader_info.is_leader = False
        
        # If no leader, elect one
        if self.leader_broker_id is None:
            # Get all alive brokers
            alive_brokers = [
                broker_id for broker_id, info in self.brokers.items()
                if current_time - info.last_heartbeat < self.election_timeout
            ]
            
            if alive_brokers:
                # Elect broker with lowest ID
                new_leader = min(alive_brokers)
                self.leader_broker_id = new_leader
                self.brokers[new_leader].is_leader = True
                logger.info(f"Elected broker {new_leader} as new leader")
    
    async def monitor_brokers(self):
        """Background task to monitor broker health"""
        while self.running:
            await asyncio.sleep(self.heartbeat_interval)
            
            async with self.lock:
                current_time = time.time()
                dead_brokers = []
                
                # Check for dead brokers
                for broker_id, info in self.brokers.items():
                    time_since_heartbeat = current_time - info.last_heartbeat
                    if time_since_heartbeat > self.election_timeout * 2:
                        dead_brokers.append(broker_id)
                
                # Remove dead brokers
                for broker_id in dead_brokers:
                    logger.warning(f"Removing dead broker {broker_id}")
                    del self.brokers[broker_id]
                    
                    # If leader died, trigger re-election
                    if broker_id == self.leader_broker_id:
                        self.leader_broker_id = None
                        await self._check_leader_election()
                
                # Log cluster status periodically
                if len(self.brokers) > 0:
                    logger.debug(f"Cluster status: {len(self.brokers)} brokers, leader: {self.leader_broker_id}")
    
    async def shutdown(self):
        """Shutdown the Zookeeper server"""
        logger.info("Shutting down Zookeeper")
        self.running = False
        
        if self.server:
            self.server.close()
            await self.server.wait_closed()


async def main():
    """Main entry point"""
    zk = ZookeeperServer()
    
    try:
        await zk.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
        await zk.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
