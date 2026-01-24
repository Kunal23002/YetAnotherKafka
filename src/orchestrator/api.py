"""
FastAPI REST API for YetAnotherKafka Orchestrator

Provides HTTP endpoints for:
- Creating/stopping producers and consumers
- Listing active containers
- Getting topics and metadata
- WebSocket for real-time updates
"""
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi.requests import Request
from pydantic import BaseModel
from typing import Optional, List
import asyncio
import logging
from pathlib import Path

from src.orchestrator.orchestrator import ContainerOrchestrator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create FastAPI app
app = FastAPI(
    title="YetAnotherKafka Orchestrator",
    description="REST API for managing Kafka-like message brokers",
    version="2.0.0"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Orchestrator instance
orchestrator = ContainerOrchestrator()

# WebSocket connections for real-time updates
active_websockets: List[WebSocket] = []

# Setup templates and static files
current_dir = Path(__file__).parent.parent
templates_dir = current_dir / "ui" / "templates"
static_dir = current_dir / "ui" / "static"

templates = Jinja2Templates(directory=str(templates_dir))
app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")


# Request/Response models
class CreateProducerRequest(BaseModel):
    topic: str
    interactive: bool = True
    broker_host: str = "broker-1"


class CreateConsumerRequest(BaseModel):
    topic: str
    consumer_id: Optional[str] = None
    from_beginning: bool = False
    broker_host: str = "broker-1"


class StopContainerRequest(BaseModel):
    container_id: str


# REST Endpoints

@app.get("/")
async def root(request: Request):
    """Serve the dashboard UI"""
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "yak-orchestrator"}


@app.post("/api/producer/create")
async def create_producer(req: CreateProducerRequest):
    """
    Create a new producer container
    
    Example:
        POST /api/producer/create
        {
            "topic": "my-topic",
            "interactive": true,
            "broker_host": "broker-1"
        }
    """
    try:
        container_info = await orchestrator.create_producer(
            topic=req.topic,
            interactive=req.interactive,
            broker_host=req.broker_host
        )
        
        # Notify WebSocket clients
        await broadcast_update({
            "type": "container_created",
            "container": {
                "id": container_info.short_id,
                "type": "producer",
                "topic": req.topic
            }
        })
        
        return {
            "success": True,
            "container_id": container_info.short_id,
            "full_id": container_info.container_id,
            "topic": req.topic,
            "type": "producer"
        }
    
    except Exception as e:
        logger.error(f"Error creating producer: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/consumer/create")
async def create_consumer(req: CreateConsumerRequest):
    """
    Create a new consumer container
    
    Example:
        POST /api/consumer/create
        {
            "topic": "my-topic",
            "consumer_id": "my-consumer",
            "from_beginning": false,
            "broker_host": "broker-1"
        }
    """
    try:
        container_info = await orchestrator.create_consumer(
            topic=req.topic,
            consumer_id=req.consumer_id,
            from_beginning=req.from_beginning,
            broker_host=req.broker_host
        )
        
        # Notify WebSocket clients
        await broadcast_update({
            "type": "container_created",
            "container": {
                "id": container_info.short_id,
                "type": "consumer",
                "topic": req.topic,
                "consumer_id": req.consumer_id
            }
        })
        
        return {
            "success": True,
            "container_id": container_info.short_id,
            "full_id": container_info.container_id,
            "topic": req.topic,
            "consumer_id": req.consumer_id,
            "type": "consumer"
        }
    
    except Exception as e:
        logger.error(f"Error creating consumer: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/container/stop")
async def stop_container(req: StopContainerRequest):
    """
    Stop a container
    
    Example:
        POST /api/container/stop
        {
            "container_id": "abc123"
        }
    """
    try:
        success = await orchestrator.stop_container(req.container_id)
        
        if success:
            # Notify WebSocket clients
            await broadcast_update({
                "type": "container_stopped",
                "container_id": req.container_id
            })
            
            return {"success": True, "container_id": req.container_id}
        else:
            raise HTTPException(status_code=404, detail="Container not found")
    
    except Exception as e:
        logger.error(f"Error stopping container: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/containers")
async def list_containers():
    """
    List all active producer/consumer containers
    
    Returns:
        List of container information
    """
    try:
        containers = await orchestrator.list_containers()
        return {
            "success": True,
            "containers": containers,
            "count": len(containers)
        }
    
    except Exception as e:
        logger.error(f"Error listing containers: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/container/{container_id}/logs")
async def get_container_logs(container_id: str, tail: int = 100):
    """Get logs from a container"""
    try:
        logs = await orchestrator.get_container_logs(container_id, tail)
        return {
            "success": True,
            "container_id": container_id,
            "logs": logs
        }
    
    except Exception as e:
        logger.error(f"Error getting logs: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/topics")
async def list_topics():
    """
    List all topics
    
    Returns:
        List of topics with producer/consumer counts
    """
    try:
        topics = await orchestrator.get_topics()
        return {
            "success": True,
            "topics": topics,
            "count": len(topics)
        }
    
    except Exception as e:
        logger.error(f"Error listing topics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/stats")
async def get_stats():
    """
    Get orchestrator statistics
    
    Returns:
        Statistics about containers and topics
    """
    try:
        stats = orchestrator.get_stats()
        return {
            "success": True,
            "stats": stats
        }
    
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# WebSocket for real-time updates
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time updates"""
    await websocket.accept()
    active_websockets.append(websocket)
    logger.info(f"WebSocket connected. Total connections: {len(active_websockets)}")
    
    try:
        # Send initial data
        containers = await orchestrator.list_containers()
        await websocket.send_json({
            "type": "initial_data",
            "containers": containers
        })
        
        # Keep connection alive and listen for messages
        while True:
            try:
                # Wait for messages (ping/pong to keep alive)
                data = await websocket.receive_text()
                logger.debug(f"Received WebSocket message: {data}")
            except WebSocketDisconnect:
                break
    
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
    
    finally:
        if websocket in active_websockets:
            active_websockets.remove(websocket)
        logger.info(f"WebSocket disconnected. Total connections: {len(active_websockets)}")


async def broadcast_update(message: dict):
    """Broadcast update to all connected WebSocket clients"""
    if not active_websockets:
        return
    
    disconnected = []
    for websocket in active_websockets:
        try:
            await websocket.send_json(message)
        except Exception as e:
            logger.error(f"Error broadcasting to WebSocket: {e}")
            disconnected.append(websocket)
    
    # Clean up disconnected clients
    for websocket in disconnected:
        if websocket in active_websockets:
            active_websockets.remove(websocket)


# Background task to periodically broadcast status
async def periodic_status_broadcast():
    """Periodically broadcast container status to WebSocket clients"""
    while True:
        await asyncio.sleep(5)  # Every 5 seconds
        
        if active_websockets:
            try:
                containers = await orchestrator.list_containers()
                stats = orchestrator.get_stats()
                
                await broadcast_update({
                    "type": "status_update",
                    "containers": containers,
                    "stats": stats
                })
            
            except Exception as e:
                logger.error(f"Error in periodic broadcast: {e}")


@app.on_event("startup")
async def startup_event():
    """Run on application startup"""
    logger.info("Starting YetAnotherKafka Orchestrator API")
    
    # Start periodic status broadcast
    asyncio.create_task(periodic_status_broadcast())


@app.on_event("shutdown")
async def shutdown_event():
    """Run on application shutdown"""
    logger.info("Shutting down orchestrator")
    await orchestrator.cleanup_all()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
