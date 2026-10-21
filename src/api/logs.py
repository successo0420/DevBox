from fastapi import APIRouter, Depends, Query, HTTPException
from fastapi.responses import StreamingResponse
from typing import Optional

from models.entities import Server
from api.containers import get_valid_server
from clients.docker_client import DockerClient
from services.log_service import LogService

router = APIRouter(prefix="/api/servers/{server_id}/containers/{container_id}/logs", tags=["logs"])

@router.get("")
def fetch_logs(
    container_id: str,
    tail: int = Query(200, ge=10, le=500),
    level: Optional[str] = Query(None, description="Filter by INFO, WARN, ERROR"),
    search: Optional[str] = Query(None, description="Keyword search"),
    server: Server = Depends(get_valid_server)
):
    try:
        client = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
        client.connect()
        logs = LogService.get_structured_logs(
            docker_client=client,
            container_id=container_id,
            tail=tail,
            level_filter=level,
            search_query=search
        )
        return {
            "server_id": server.id,
            "container_id": container_id,
            "count": len(logs),
            "entries": logs
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/stream")
def stream_logs_live(
    container_id: str,
    server: Server = Depends(get_valid_server)
):
    """Live SSE stream that your Android app or browser can watch in real time."""
    client = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
    client.connect()
    return StreamingResponse(
        LogService.stream_container_logs(client, container_id),
        media_type="text/event-stream"
    )