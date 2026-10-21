from fastapi import APIRouter, HTTPException, BackgroundTasks, Depends
from sqlalchemy.orm import Session
from pydantic import BaseModel
from datetime import datetime, timezone
import uuid

from src.clients.docker_client import DockerClient
from src.database.database import get_db, SessionLocal
from src.database.models.entities import Server, Application, Job, JobEvent, AuditEvent
from src.database.models.schemas import RestartRequest
router = APIRouter(prefix="/api", tags=["containers"])



# --- Reusable Dependency to Fetch & Validate Server from Registry ---
def get_valid_server(server_id: str, db: Session = Depends(get_db)) -> Server:
    server = db.query(Server).filter(Server.id == server_id).first()
    if not server:
        raise HTTPException(status_code=404, detail=f"Server '{server_id}' not found in registry")
    if not server.enabled:
        raise HTTPException(status_code=403, detail=f"Server '{server_id}' is currently disabled")
    return server


# --- Background Worker Function ---
def execute_restart_worker(host_id: str, container_id: str, job_id: str, reason: str, actor: str = "android-client"):
    """
    Runs outside the HTTP request lifecycle.
    Must create its own SessionLocal() because the request's 'db' session is already closed!
    """
    with SessionLocal() as db:
        server = get_valid_server(host_id, db)
        job = db.query(Job).filter(Job.id == job_id).first()

        if not server or not job:
            return

        # 1. Mark job as running
        job.status = "running"
        job.progress = 25
        db.add(JobEvent(job_id=job.id, level="INFO", message=f"Connecting to {server.address} via {server.connector_type}"))
        db.commit()

        try:
            # 2. Connect to Docker and restart
            docker_conn = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
            docker_conn.connect()
            docker_conn.restart_container(container_id)

            # 3. Update job & server state on success
            job.status = "completed"
            job.progress = 100
            server.last_seen_at = datetime.now(timezone.utc)
            server.status = "healthy"

            db.add(JobEvent(job_id=job.id, level="INFO", message=f"Successfully restarted '{container_id}'"))
            db.add(AuditEvent(
                actor=actor,
                action="restart_container",
                target=f"{host_id}:{container_id}",
                result="completed",
                request_metadata={"reason": reason, "job_id": job_id}
            ))
            db.commit()

        except Exception as exc:
            # 4. Record failure state
            job.status = "failed"
            job.error_summary = str(exc)
            db.add(JobEvent(job_id=job.id, level="ERROR", message=f"Restart failed: {str(exc)}"))
            db.add(AuditEvent(
                actor=actor,
                action="restart_container",
                target=f"{host_id}:{container_id}",
                result="failed",
                request_metadata={"reason": reason, "error": str(exc)}
            ))
            db.commit()


# --- API Endpoints ---

@router.get("/servers/{server_id}/containers")
def list_containers(
    server: Server = Depends(get_valid_server),
    db: Session = Depends(get_db)
):
    try:
        client = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
        client.connect()
        containers = client.list_containers()

        # Update server health in the registry since connection succeeded
        server.status = "healthy"
        server.last_seen_at = datetime.now(timezone.utc)
        db.commit()

        # Cross-reference with Application Registry to flag protected containers
        apps_on_host = db.query(Application).filter(
            Application.allowed_hosts.contains([server.id])
        ).all()
        protected_names = {
            c_name for app in apps_on_host for c_name in (app.protected_containers or [])
        }

        # Enrich live container data with registry protection status
        for c in containers:
            c["protected"] = c.get("name") in protected_names

        return {"server_id": server.id, "containers": containers}

    except Exception as e:
        server.status = "unreachable"
        db.commit()
        raise HTTPException(status_code=502, detail=f"Docker host unreachable: {str(e)}")


@router.get("/servers/{server_id}/containers/{container_id}/logs")
def get_container_logs(
    container_id: str,
    tail: int = 100,
    server: Server = Depends(get_valid_server)
):
    try:
        client = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
        client.connect()

        raw_logs = client.get_bounded_logs(container_id, tail=tail)
        return {"server_id": server.id, "container_id": container_id, "tail": tail, "logs": raw_logs}
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/servers/{server_id}/containers/restart", status_code=202)
def request_restart(
    payload: RestartRequest,
    background_tasks: BackgroundTasks,
    server: Server = Depends(get_valid_server),
    db: Session = Depends(get_db)
):
    # Optional Guardrail: Check if the container is marked protected in the Application Registry
    apps_on_host = db.query(Application).filter(
        Application.allowed_hosts.contains([server.id])
    ).all()
    protected_names = {
        c_name for app in apps_on_host for c_name in (app.protected_containers or [])
    }

    if payload.container_id in protected_names:
        raise HTTPException(
            status_code=403,
        )

    # 1. Create the Job row in PostgreSQL before queuing
    job_id = str(uuid.uuid4())
    new_job = Job(
        id=job_id,
        type="container_restart",
        status="queued",
        progress=0
    )
    db.add(new_job)
    db.commit()

    # 2. Enqueue the background task
    background_tasks.add_task(
        execute_restart_worker,
        host_id=server.id,
        container_id=payload.container_id,
        job_id=job_id,
        reason=payload.reason
    )

    return {
        "job_id": job_id,
        "status": "queued",
        "action": "restart",
        "server_id": server.id,
        "target": payload.container_id
    }