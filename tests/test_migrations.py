import os
import uuid

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text


def test_initial_migration_adopts_legacy_schema_without_losing_rows():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.fail("TEST_DATABASE_URL must point to an isolated disposable PostgreSQL database")
    admin = create_engine(url)
    if admin.dialect.name != "postgresql":
        pytest.fail("TEST_DATABASE_URL must use PostgreSQL")
    schema = f"devbox_migration_{uuid.uuid4().hex}"
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "CREATE TABLE devbox_servers ("
                    "id VARCHAR(64) PRIMARY KEY, name VARCHAR(128) NOT NULL, "
                    "address VARCHAR(255) NOT NULL, connector_type VARCHAR(32), "
                    "ssh_user VARCHAR(64), ssh_key_path VARCHAR(255), enabled BOOLEAN, "
                    "status VARCHAR(32), last_seen_at TIMESTAMPTZ)"
                )
            )
            connection.execute(
                text(
                    "CREATE TABLE devbox_applications ("
                    "id VARCHAR(64) PRIMARY KEY, display_name VARCHAR(128) NOT NULL, "
                    "management_mode VARCHAR(32), repository VARCHAR(255), branch VARCHAR(64), "
                    "working_dir VARCHAR(255) NOT NULL, compose_path VARCHAR(255), "
                    "allowed_hosts JSONB, protected_containers JSONB, "
                    "health_check_url VARCHAR(255), hostname_route VARCHAR(255), "
                    "upstream_port INTEGER)"
                )
            )
            connection.execute(
                text(
                    "CREATE TABLE devbox_jobs ("
                    "id VARCHAR(36) PRIMARY KEY, type VARCHAR(64) NOT NULL, "
                    "status VARCHAR(32), progress INTEGER, attempt_count INTEGER, "
                    "error_summary TEXT, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO devbox_servers "
                    "(id, name, address, connector_type, ssh_user, enabled, status) "
                    "VALUES ('legacy-node', 'Legacy node', '127.0.0.1', 'ssh', 'devbox', true, 'healthy')"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO devbox_applications "
                    "(id, display_name, management_mode, branch, working_dir, allowed_hosts, protected_containers) "
                    "VALUES ('legacy-app', 'Legacy app', 'monitor_only', 'main', '/opt/app', "
                    "'[\"legacy-node\"]', '[]')"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO devbox_jobs (id, type, status, progress, attempt_count) "
                    "VALUES ('legacy-job', 'container_restart', 'queued', 0, 0)"
                )
            )

        config = Config("alembic.ini")
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT status_since FROM devbox_servers WHERE id='legacy-node'")
            ).scalar_one() is None
            assert connection.execute(
                text(
                    "SELECT source, status FROM devbox_applications WHERE id='legacy-app'"
                )
            ).one() == ("registry", "unknown")
            assert connection.execute(
                text(
                    "SELECT max_attempts, payload FROM devbox_jobs WHERE id='legacy-job'"
                )
            ).one() == (3, {})
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()
