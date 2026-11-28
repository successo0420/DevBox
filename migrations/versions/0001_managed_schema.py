"""Create DevBox schema and adopt columns from pre-Alembic installs.

Revision ID: 0001_managed_schema
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect, text
from sqlalchemy.dialects import postgresql

revision = "0001_managed_schema"
down_revision = None
branch_labels = None
depends_on = None

_LEGACY_COLUMNS = (
    "ALTER TABLE devbox_servers ADD COLUMN IF NOT EXISTS last_checked_at TIMESTAMPTZ",
    "ALTER TABLE devbox_servers ADD COLUMN IF NOT EXISTS status_since TIMESTAMPTZ",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS status VARCHAR(32) NOT NULL DEFAULT 'unknown'",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS last_seen_host VARCHAR(64)",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS last_checked_at TIMESTAMPTZ",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS status_since TIMESTAMPTZ",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS source VARCHAR(32) NOT NULL DEFAULT 'registry'",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS health_status VARCHAR(32)",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS health_status_code INTEGER",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS health_checked_at TIMESTAMPTZ",
    "ALTER TABLE devbox_applications ADD COLUMN IF NOT EXISTS health_status_since TIMESTAMPTZ",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 3",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS payload JSONB NOT NULL DEFAULT '{}'::jsonb",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ NOT NULL DEFAULT now()",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS locked_at TIMESTAMPTZ",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS worker_id VARCHAR(128)",
    "ALTER TABLE devbox_jobs ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ",
)


def upgrade() -> None:
    bind = op.get_bind()
    existing = set(inspect(bind).get_table_names())

    if "devbox_servers" not in existing:
        op.create_table(
            "devbox_servers",
            sa.Column("id", sa.String(64), primary_key=True),
            sa.Column("name", sa.String(128), nullable=False),
            sa.Column("address", sa.String(255), nullable=False),
            sa.Column("connector_type", sa.String(32), nullable=False),
            sa.Column("ssh_user", sa.String(64), nullable=False),
            sa.Column("ssh_key_path", sa.String(255)),
            sa.Column("enabled", sa.Boolean(), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("last_seen_at", sa.DateTime(timezone=True)),
            sa.Column("last_checked_at", sa.DateTime(timezone=True)),
            sa.Column("status_since", sa.DateTime(timezone=True)),
        )
    if "devbox_applications" not in existing:
        op.create_table(
            "devbox_applications",
            sa.Column("id", sa.String(64), primary_key=True),
            sa.Column("display_name", sa.String(128), nullable=False),
            sa.Column("management_mode", sa.String(32), nullable=False),
            sa.Column("repository", sa.String(255)),
            sa.Column("branch", sa.String(64), nullable=False),
            sa.Column("working_dir", sa.String(255), nullable=False),
            sa.Column("compose_path", sa.String(255), nullable=False),
            sa.Column("allowed_hosts", postgresql.JSONB(), nullable=False),
            sa.Column("protected_containers", postgresql.JSONB(), nullable=False),
            sa.Column("health_check_url", sa.String(255)),
            sa.Column("health_status", sa.String(32)),
            sa.Column("health_status_code", sa.Integer()),
            sa.Column("health_checked_at", sa.DateTime(timezone=True)),
            sa.Column("health_status_since", sa.DateTime(timezone=True)),
            sa.Column("hostname_route", sa.String(255)),
            sa.Column("upstream_port", sa.Integer()),
            sa.Column("source", sa.String(32), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("last_seen_host", sa.String(64)),
            sa.Column("last_checked_at", sa.DateTime(timezone=True)),
            sa.Column("status_since", sa.DateTime(timezone=True)),
        )
    if "devbox_deployments" not in existing:
        op.create_table(
            "devbox_deployments",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column(
                "application_id",
                sa.String(64),
                sa.ForeignKey("devbox_applications.id"),
                nullable=False,
            ),
            sa.Column(
                "host_id",
                sa.String(64),
                sa.ForeignKey("devbox_servers.id"),
                nullable=False,
            ),
            sa.Column("commit_or_digest", sa.String(128)),
            sa.Column("requested_by", sa.String(128), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("dry_run", sa.Boolean(), nullable=False),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("finished_at", sa.DateTime(timezone=True)),
            sa.Column(
                "rollback_of",
                sa.String(36),
                sa.ForeignKey("devbox_deployments.id"),
            ),
        )
    if "devbox_jobs" not in existing:
        op.create_table(
            "devbox_jobs",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("type", sa.String(64), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("progress", sa.Integer(), nullable=False),
            sa.Column("attempt_count", sa.Integer(), nullable=False),
            sa.Column("max_attempts", sa.Integer(), nullable=False),
            sa.Column("payload", postgresql.JSONB(), nullable=False),
            sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("locked_at", sa.DateTime(timezone=True)),
            sa.Column("worker_id", sa.String(128)),
            sa.Column("finished_at", sa.DateTime(timezone=True)),
            sa.Column("error_summary", sa.Text()),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "devbox_job_events" not in existing:
        op.create_table(
            "devbox_job_events",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column(
                "job_id",
                sa.String(36),
                sa.ForeignKey("devbox_jobs.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
            sa.Column("level", sa.String(16), nullable=False),
            sa.Column("message", sa.Text(), nullable=False),
            sa.Column("safe_metadata", postgresql.JSONB(), nullable=False),
        )
    if "devbox_audit_events" not in existing:
        op.create_table(
            "devbox_audit_events",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("actor", sa.String(128), nullable=False),
            sa.Column("action", sa.String(64), nullable=False),
            sa.Column("target", sa.String(128), nullable=False),
            sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
            sa.Column("result", sa.String(32), nullable=False),
            sa.Column("request_metadata", postgresql.JSONB(), nullable=False),
        )
    if "devbox_api_tokens" not in existing:
        op.create_table(
            "devbox_api_tokens",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("name", sa.String(128), nullable=False, unique=True),
            sa.Column("token_hash", sa.String(64), nullable=False, unique=True),
            sa.Column("scopes", postgresql.JSONB(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("revoked_at", sa.DateTime(timezone=True)),
        )
    if "devbox_idempotency_records" not in existing:
        op.create_table(
            "devbox_idempotency_records",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column(
                "token_id",
                sa.String(36),
                sa.ForeignKey("devbox_api_tokens.id"),
                nullable=False,
            ),
            sa.Column("action", sa.String(64), nullable=False),
            sa.Column("key", sa.String(128), nullable=False),
            sa.Column("request_hash", sa.String(64), nullable=False),
            sa.Column(
                "job_id",
                sa.String(36),
                sa.ForeignKey("devbox_jobs.id"),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.UniqueConstraint(
                "token_id",
                "action",
                "key",
                name="uq_devbox_idempotency",
            ),
        )
    if "devbox_webhook_deliveries" not in existing:
        op.create_table(
            "devbox_webhook_deliveries",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("delivery_key", sa.String(128), nullable=False, unique=True),
            sa.Column("request_hash", sa.String(64), nullable=False),
            sa.Column(
                "job_id",
                sa.String(36),
                sa.ForeignKey("devbox_jobs.id"),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "devbox_system_events" not in existing:
        op.create_table(
            "devbox_system_events",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("event_type", sa.String(64), nullable=False),
            sa.Column("target_type", sa.String(32), nullable=False),
            sa.Column("target_id", sa.String(128), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("data", postgresql.JSONB(), nullable=False),
        )
    if "devbox_stream_tickets" not in existing:
        op.create_table(
            "devbox_stream_tickets",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column(
                "token_id",
                sa.String(36),
                sa.ForeignKey("devbox_api_tokens.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("ticket_hash", sa.String(64), nullable=False, unique=True),
            sa.Column("stream_type", sa.String(16), nullable=False),
            sa.Column("target", postgresql.JSONB(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("consumed_at", sa.DateTime(timezone=True)),
        )

    bind = op.get_bind()
    for statement in _LEGACY_COLUMNS:
        bind.execute(text(statement))

    existing_indexes = {
        (table, index["name"])
        for table in ("devbox_system_events",)
        for index in inspect(bind).get_indexes(table)
    }
    for table, column, index_name in (
        ("devbox_system_events", "event_type", "ix_devbox_system_events_event_type"),
        ("devbox_system_events", "created_at", "ix_devbox_system_events_created_at"),
    ):
        if (table, index_name) not in existing_indexes:
            op.create_index(index_name, table, [column])


def downgrade() -> None:
    raise NotImplementedError("The initial schema migration is intentionally non-destructive")
