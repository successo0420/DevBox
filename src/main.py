import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy.orm import Session

from src.database.database import get_db
from src.database.models.entities import Application, AuditEvent, Job, Server
from src.database.models.schemas import (
    ApplicationRead,
    DeployRequest,
    JobResponse,
    ServerRead,
)
from src.services.startup_seed import probe_infrastructure, seed_registry


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Create tables, add new columns, seed servers/apps from registry.yaml.
    #    DB-only, so it's fast and safe to run inline.
    seed_registry()

    # 2. Find out what is actually up. This opens SSH connections, so run it in a
    #    worker thread and let the API start serving immediately. Statuses fill in
    #    as the probe finishes. Set DEVBOX_SKIP_STARTUP_PROBE=1 to disable (e.g.
    #    when developing away from the Tailscale network).
    if os.getenv("DEVBOX_SKIP_STARTUP_PROBE") != "1":
        app.state.startup_probe = asyncio.create_task(
            asyncio.to_thread(probe_infrastructure)
        )
    yield


app = FastAPI(title="DevBox Control Plane", lifespan=lifespan)
db: Session = Depends(get_db)


@app.get("/api/servers", response_model=list[ServerRead])
def list_servers(db: Session = db):
    return db.query(Server).all()


@app.get("/api/applications", response_model=list[ApplicationRead])
def list_applications(db: Session = db):
    return db.query(Application).all()


@app.post("/api/deployments", response_model=JobResponse, status_code=202)
def request_deployment(payload: DeployRequest, db: Session = db):
    # 1. Verify Application exists and allows deployments
    app_entry = (
        db.query(Application).filter(Application.id == payload.application_id).first()
    )
    if not app_entry:
        raise HTTPException(status_code=404, detail="Application not registered")
    if app_entry.management_mode != "full_deploy":
        raise HTTPException(
            status_code=403,
            detail="Application is in monitor_only mode and cannot be redeployed",
        )

    # 2. Verify Target Host is allowed
    if payload.host_id not in app_entry.allowed_hosts:
        raise HTTPException(
            status_code=403,
            detail=f"Host {payload.host_id} is not an allowed target for {app_entry.id}",
        )

    # 3. Create Job and Audit Event in PostgreSQL
    new_job = Job(type="app_deploy", status="queued", progress=0)
    audit = AuditEvent(
        actor=payload.requested_by,
        action="trigger_deploy",
        target=f"{payload.host_id}:{payload.application_id}",
        result="queued",
    )
    db.add(new_job)
    db.add(audit)
    db.commit()
    db.refresh(new_job)

    # (Next step: push new_job.id to Redis queue on 100.99.6.15:6379)
    return new_job


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=8085, reload=True)
