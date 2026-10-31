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

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from src.clients.docker_client import ContainerSnapshot, DockerClient
from src.database.models.entities import Application, Server

COMPOSE_PROJECT = "com.docker.compose.project"
COMPOSE_WORKDIR = "com.docker.compose.project.working_dir"
COMPOSE_CONFIG_FILES = "com.docker.compose.project.config_files"


def register_discovered_projects(
    db: Session, server_id: str, containers: Iterable[ContainerSnapshot]
) -> int:
    """
    Upsert one Application per Compose project found in `containers`.
    Does not commit - the caller owns the transaction.
    Returns the number of distinct projects seen.
    """
    projects: dict[str, dict] = {}

    for c in containers:
        project = c.labels.get(COMPOSE_PROJECT)
        working_dir = c.labels.get(COMPOSE_WORKDIR)
        if not project or not working_dir:
            continue  # standalone container, not part of a Compose project

        info = projects.setdefault(
            project,
            {
                "working_dir": working_dir,
                "config_files": c.labels.get(
                    COMPOSE_CONFIG_FILES, "docker-compose.yml"
                ),
                "labels": {},
                "protected": [],
            },
        )
        # devbox.* labels may sit on any container; first one found wins
        for key, value in c.labels.items():
            if key.startswith("devbox."):
                info["labels"].setdefault(key, value)
        if c.labels.get("devbox.protected", "false").lower() == "true":
            info["protected"].append(c.name)

    # A registered app may own a Compose project under a different id (e.g. registry
    # id "node-1-core" vs. Compose project "core" from /opt/stacks/core). Don't
    # register those a second time.
    owned_dirs = {
        (wd or "").rstrip("/")
        for (wd,) in db.query(Application.working_dir).filter(
            Application.id.notin_(list(projects))
        )
    }

    for project, info in projects.items():
        if info["working_dir"].rstrip("/") in owned_dirs:
            continue
        labels = info["labels"]
        try:
            port = int(labels["devbox.port"]) if "devbox.port" in labels else None
        except ValueError:
            port = None

        stmt = insert(Application).values(
            id=project,
            display_name=labels.get(
                "devbox.display_name", project.replace("-", " ").title()
            ),
            management_mode=labels.get("devbox.mode", "monitor_only"),
            working_dir=info["working_dir"],
            compose_path=info["config_files"].split(",")[0],
            allowed_hosts=[server_id],
            protected_containers=info["protected"],
            hostname_route=labels.get("devbox.route"),
            upstream_port=port,
            last_seen_host=server_id,
        )
        db.execute(
            stmt.on_conflict_do_update(
                index_elements=["id"],
                set_={"last_seen_host": server_id},
            )
        )

    return len(projects)


def auto_discover_applications(db: Session) -> None:
    """Stand-alone variant: scan every enabled server and register projects."""
    for server in db.query(Server).filter(Server.enabled.is_(True)).all():
        client = DockerClient(
            host_address=server.address,
            ssh_user=server.ssh_user,
            connector_type=server.connector_type,
        )
        try:
            containers = client.snapshot_containers()
        except Exception as e:
            print(f"Failed to connect to server {server.address}: {e}")
            continue
        finally:
            client.close()
        register_discovered_projects(db, server.id, containers)

    db.commit()
