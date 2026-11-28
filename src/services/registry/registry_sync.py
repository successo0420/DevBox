import yaml
from pathlib import Path
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert
from src.database.models.entities import Server, Application

def sync_registry_from_yaml(db: Session, yaml_path: str = "registry.yaml") -> None:
    path = Path(yaml_path)
    if not path.exists():
        return

    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    # Upsert Servers
    for srv in data.get("servers", []):
        stmt = insert(Server).values(**srv)
        stmt = stmt.on_conflict_do_update(
            index_elements=["id"],
            set_={
                "name": stmt.excluded.name,
                "address": stmt.excluded.address,
                "connector_type": stmt.excluded.connector_type,
                "ssh_user": stmt.excluded.ssh_user,
                "ssh_key_path": stmt.excluded.ssh_key_path,
            }
        )
        db.execute(stmt)

    # Upsert Applications
    for app_data in data.get("applications", []):
        source = app_data.get("source", "registry")
        if source not in {"registry", "ci"}:
            raise ValueError("Registry application source must be 'registry' or 'ci'")
        values = {**app_data, "source": source}
        stmt = insert(Application).values(**values)
        stmt = stmt.on_conflict_do_update(
            index_elements=["id"],
            set_={
                "source": stmt.excluded.source,
                "display_name": stmt.excluded.display_name,
                "management_mode": 
                    stmt.excluded.management_mode,
                "working_dir": stmt.excluded.working_dir,
                "compose_path": stmt.excluded.compose_path,
                "allowed_hosts": stmt.excluded.allowed_hosts,
                "protected_containers": stmt.excluded.protected_containers,
                "health_check_url": stmt.excluded.health_check_url,
                "hostname_route": stmt.excluded.hostname_route,
                "upstream_port": stmt.excluded.upstream_port,
            }
        )
        db.execute(stmt)

    db.commit()