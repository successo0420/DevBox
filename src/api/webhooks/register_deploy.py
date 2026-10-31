import uuid

import yaml
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from models.entities import Application, AuditEvent, Deployment, Job
from pydantic import BaseModel
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from database import get_db

router = APIRouter(prefix="/api/webhooks", tags=["webhooks"])


class RunnerDeployPayload(BaseModel):
    repository: str  # e.g., "git@github.com:successoguntuyi/study-planner.git"
    branch: str  # e.g., "main"
    commit_sha: str  # e.g., "8f3a1b2c"
    devbox_yaml_raw: str  # Raw contents of devbox.yaml read by the runner


@router.post("/ci-deploy", status_code=202)
def handle_ci_push(
    payload: RunnerDeployPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    # 1. Parse the devbox.yaml file from the repo
    try:
        manifest = yaml.safe_load(payload.devbox_yaml_raw)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid devbox.yaml syntax: {e}")

    app_id = manifest.get("app_id")
    target_host = manifest.get("target_host", "node-1")
    if not app_id:
        raise HTTPException(
            status_code=400, detail="devbox.yaml missing required 'app_id'"
        )

    # 2. Jail working directory on the target host
    working_dir = f"/opt/apps/{app_id}"
    routing = manifest.get("routing", {})
    health = manifest.get("health_check", {})

    # 3. Auto-Register (or Update) the Application in PostgreSQL
    stmt = (
        insert(Application)
        .values(
            id=app_id,
            display_name=manifest.get("display_name", app_id),
            management_mode="full_deploy",
            repository=payload.repository,
            branch=payload.branch,
            working_dir=working_dir,
            compose_path=manifest.get("compose_file", "docker-compose.yml"),
            allowed_hosts=[target_host],
            protected_containers=[],
            health_check_url=health.get("path"),
            hostname_route=routing.get("hostname"),
            upstream_port=routing.get("upstream_port"),
        )
        .on_conflict_do_update(
            index_elements=["id"],
            set_={
                "display_name": manifest.get("display_name", app_id),
                "repository": payload.repository,
                "branch": payload.branch,
                "compose_path": manifest.get("compose_file", "docker-compose.yml"),
                "hostname_route": routing.get("hostname"),
                "upstream_port": routing.get("upstream_port"),
            },
        )
    )
    db.execute(stmt)

    # 4. Create the Deployment & Job records
    deployment_id = str(uuid.uuid4())
    job_id = str(uuid.uuid4())

    db.add(
        Deployment(
            id=deployment_id,
            application_id=app_id,
            host_id=target_host,
            commit_or_digest=payload.commit_sha,
            requested_by="ci-runner",
            status="queued",
        )
    )
    db.add(Job(id=job_id, type="app_deploy", status="queued", progress=0))
    db.add(
        AuditEvent(
            actor="ci-runner",
            action="auto_register_and_deploy",
            target=f"{target_host}:{app_id}",
            result="queued",
            request_metadata={"commit": payload.commit_sha},
        )
    )
    db.commit()

    # 5. Trigger the actual git clone/pull + docker compose up worker
    # background_tasks.add_task(run_deployment_worker, deployment_id, job_id)

    return {
        "status": "queued",
        "app_id": app_id,
        "target_host": target_host,
        "deployment_id": deployment_id,
        "job_id": job_id,
    }
