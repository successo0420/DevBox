from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert
from database.models.entities import Server, Application
from clients.docker_client import DockerClient

def auto_discover_applications(db: Session):
    """Scans all enabled servers and auto-registers Compose projects into PostgreSQL."""
    servers = db.query(Server).filter(Server.enabled == True).all()

    for server in servers:
        try:
            client = DockerClient(host_address=server.address, ssh_user=server.ssh_user)
            client.connect()
            # Retrieve raw docker.models.containers.Container objects
            raw_containers = client.client.containers.list(all=True)
        except Exception as e:
            print(f"Failed to connect to server {server.address}: {e}")
            continue

        for c in raw_containers:
            labels = c.labels or {}

            # Docker Compose automatically injects these 3 labels on every compose container:
            project_name = labels.get("com.docker.compose.project")
            working_dir = labels.get("com.docker.compose.project.working_dir")
            config_files = labels.get("com.docker.compose.project.config_files", "docker-compose.yml")

            if not project_name or not working_dir:
                continue  # Skip standalone non-compose containers

            # Read optional custom devbox.* labels if present, otherwise use smart defaults
            display_name = labels.get("devbox.display_name", project_name.replace("-", " ").title())
            mode = labels.get("devbox.mode", "monitor_only")  # Safe default!
            route = labels.get("devbox.route")
            port = labels.get("devbox.port")
            is_protected = labels.get("devbox.protected", "false").lower() == "true"

            stmt = insert(Application).values(
                id=project_name,
                display_name=display_name,
                management_mode=mode,
                working_dir=working_dir,
                compose_path=config_files.split(",")[0],
                allowed_hosts=[server.id],
                protected_containers=[c.name] if is_protected else [],
                hostname_route=route,
                upstream_port=int(port) if port else None,
            ).on_conflict_do_update(
                index_elements=["id"],
                set_={
                    "working_dir": working_dir,
                    "last_seen_host": server.id,
                }
            )
            db.execute(stmt)

    db.commit()