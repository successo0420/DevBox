"""
Auto-discovery of Docker Compose projects.

Any Compose project found running on an enabled server that is NOT already in
the registry gets inserted as a `monitor_only` application (safe default).
Applications that ARE in registry.yaml are never modified here beyond
`last_seen_host` - the registry is the source of truth for their config.

Optional per-project labels (put them on any container of the project):
    devbox.display_name   Human-friendly name
    devbox.mode           "monitor_only" (default) | "full_deploy"
    devbox.route          Hostname route, e.g. docker.finance
    devbox.port           Upstream port
    devbox.protected      "true" -> this container is added to protected_containers
"""

from collections.abc import Iterable
from typing import TypedDict

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from src.clients.docker_client import ContainerSnapshot, client_for
from src.contracts.deployment import is_valid_app_id
from src.database.models.entities import Application, Server

COMPOSE_PROJECT = "com.docker.compose.project"
COMPOSE_WORKDIR = "com.docker.compose.project.working_dir"
COMPOSE_CONFIG_FILES = "com.docker.compose.project.config_files"


class ProjectInfo(TypedDict):
    working_dir: str
    config_files: str
    labels: dict[str, str]
    protected: list[str]


def _collect_project_info(
    containers: Iterable[ContainerSnapshot],
) -> dict[str, ProjectInfo]:
    projects: dict[str, ProjectInfo] = {}
    for container in containers:
        project = container.labels.get(COMPOSE_PROJECT)
        working_dir = container.labels.get(COMPOSE_WORKDIR)
        if not project or not working_dir:
            continue
        project_id = project.lower().replace("_", "-")
        if not is_valid_app_id(project_id):
            continue
        info = projects.setdefault(
            project_id,
            {
                "working_dir": working_dir,
                "config_files": container.labels.get(
                    COMPOSE_CONFIG_FILES, "docker-compose.yml"
                ),
                "labels": {},
                "protected": [],
            },
        )
        for key, value in container.labels.items():
            if key.startswith("devbox."):
                info["labels"].setdefault(key, value)
        if container.labels.get("devbox.protected", "false").lower() == "true":
            info["protected"].append(container.name)
    return projects


def _owned_registry_dirs(db: Session, projects: dict[str, ProjectInfo]) -> set[str]:
    return {
        (working_dir or "").rstrip("/")
        for (working_dir,) in db.query(Application.working_dir).filter(
            Application.source == "registry",
            Application.id.notin_(list(projects)),
        )
    }


def _discovered_id(
    db: Session,
    server_id: str,
    project_id: str,
    project_info: ProjectInfo,
    existing: Application | None,
) -> str:
    if existing is not None:
        if server_id in (existing.allowed_hosts or []):
            return project_id
        return f"{server_id}-{project_id}"[:63]
    existing_other_host = (
        db.query(Application)
        .filter(
            Application.source == "discovered",
            Application.working_dir == project_info["working_dir"],
            ~Application.allowed_hosts.contains([server_id]),
        )
        .first()
    )
    return f"{server_id}-{project_id}"[:63] if existing_other_host else project_id


def _application_values(
    project_id: str,
    discovered_id: str,
    project_info: ProjectInfo,
    server_id: str,
) -> dict:
    labels = project_info["labels"]
    try:
        port = int(labels["devbox.port"]) if "devbox.port" in labels else None
    except ValueError:
        port = None
    return {
        "id": discovered_id,
        "display_name": labels.get(
            "devbox.display_name", project_id.replace("-", " ").title()
        ),
        "management_mode": (
            "full_deploy" if labels.get("devbox.mode") == "full_deploy"
            else "monitor_only"
        ),
        "working_dir": project_info["working_dir"],
        "compose_path": project_info["config_files"].split(",")[0],
        "allowed_hosts": [server_id],
        "protected_containers": project_info["protected"],
        "health_check_url": labels.get("devbox.health_check_url"),
        "hostname_route": labels.get("devbox.route"),
        "upstream_port": port,
        "last_seen_host": server_id,
        "source": "discovered",
    }


def _upsert_discovered_application(db: Session, values: dict) -> None:
    statement = insert(Application).values(**values)
    db.execute(
        statement.on_conflict_do_update(
            index_elements=["id"],
            set_={
                key: getattr(statement.excluded, key)
                for key in values
                if key not in {"id", "source"}
            },
            where=Application.source == "discovered",
        )
    )


def register_discovered_projects(
    db: Session, server_id: str, containers: Iterable[ContainerSnapshot]
) -> int:
    """
    Upsert one Application per Compose project found in `containers`.
    Does not commit - the caller owns the transaction.
    Returns the number of distinct projects seen.
    """
    projects = _collect_project_info(containers)

    # A registered app may own a Compose project under a different id (e.g. registry
    # id "node-1-core" vs. Compose project "core" from /opt/stacks/core). Don't
    # register those a second time.
    owned_dirs = _owned_registry_dirs(db, projects)

    for project_id, info in projects.items():
        existing = db.get(Application, project_id)
        if existing and existing.source != "discovered":
            existing.last_seen_host = server_id
            continue
        if info["working_dir"].rstrip("/") in owned_dirs:
            continue
        discovered_id = _discovered_id(
            db,
            server_id,
            project_id,
            info,
            existing,
        )
        _upsert_discovered_application(
            db,
            _application_values(project_id, discovered_id, info, server_id),
        )
        if existing and discovered_id == project_id:
            db.expire(existing)

    return len(projects)


def auto_discover_applications(db: Session) -> None:
    """Stand-alone variant: scan every enabled server and register projects."""
    for server in db.query(Server).filter(Server.enabled.is_(True)).all():
        client = client_for(server)
        try:
            containers = client.snapshot_containers()
        except Exception as e:
            print(f"Failed to connect to server {server.address}: {e}")
            continue
        finally:
            client.close()
        register_discovered_projects(db, server.id, containers)

    db.commit()
