"""initial schema

Revision ID: 20261204_01
Revises:
Create Date: 2026-12-04
"""
import sqlalchemy as sa

from alembic import op

revision = "20261204_01"
down_revision = None
branch_labels = None
depends_on = None

TIMESTAMP = sa.DateTime(timezone=True)


def _fk(target: str) -> sa.ForeignKey:
    return sa.ForeignKey(target, ondelete="CASCADE")


def upgrade() -> None:
    op.create_table(
        "site_users",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("username", sa.String(100), nullable=False),
        sa.Column("password_hash", sa.String(255), nullable=False),
        sa.Column("role", sa.Enum("admin", "user", name="userrole"), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False),
    )
    op.create_index("ix_site_users_username", "site_users", ["username"], unique=True)

    op.create_table(
        "telegram_groups",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("telegram_id", sa.String(100), nullable=True, unique=True),
        sa.Column("title", sa.String(255), nullable=False),
        sa.Column("username", sa.String(255), nullable=True),
        sa.Column("last_run_status", sa.String(30), nullable=True),
        sa.Column("last_run_at", TIMESTAMP, nullable=True),
        sa.Column("created_at", TIMESTAMP, nullable=False),
    )

    op.create_table(
        "group_access",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("user_id", sa.Integer(), _fk("site_users.id"), nullable=False),
        sa.Column("group_id", sa.Integer(), _fk("telegram_groups.id"), nullable=False),
        sa.UniqueConstraint("user_id", "group_id", name="uq_group_access"),
    )
    op.create_index("ix_group_access_user_id", "group_access", ["user_id"])
    op.create_index("ix_group_access_group_id", "group_access", ["group_id"])

    op.create_table(
        "telegram_accounts",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("telegram_id", sa.String(100), nullable=False),
        sa.Column("first_name", sa.String(255), nullable=True),
        sa.Column("last_name", sa.String(255), nullable=True),
        sa.Column("username", sa.String(255), nullable=True),
        sa.Column("is_bot_api", sa.Boolean(), nullable=True),
        sa.Column("manual_source", sa.Boolean(), nullable=False),
        sa.Column("automatic_source", sa.Boolean(), nullable=False),
        sa.Column("active_observation", sa.Boolean(), nullable=False),
        sa.Column("unavailable_reason", sa.String(500), nullable=True),
        sa.Column("updated_at", TIMESTAMP, nullable=False),
    )
    op.create_index(
        "ix_telegram_accounts_telegram_id", "telegram_accounts", ["telegram_id"], unique=True
    )

    op.create_table(
        "memberships",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.Integer(), _fk("telegram_accounts.id"), nullable=False),
        sa.Column("group_id", sa.Integer(), _fk("telegram_groups.id"), nullable=False),
        sa.Column("added_at", TIMESTAMP, nullable=False),
        sa.Column("active_observation", sa.Boolean(), nullable=False),
        sa.Column("manual_source", sa.Boolean(), nullable=False),
        sa.Column("automatic_source", sa.Boolean(), nullable=False),
        sa.UniqueConstraint("account_id", "group_id", name="uq_membership"),
    )
    op.create_index("ix_memberships_account_id", "memberships", ["account_id"])
    op.create_index("ix_memberships_group_id", "memberships", ["group_id"])

    op.create_table(
        "analysis_results",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("account_id", sa.Integer(), _fk("telegram_accounts.id"), nullable=False),
        sa.Column("group_id", sa.Integer(), _fk("telegram_groups.id"), nullable=False),
        sa.Column(
            "category",
            sa.Enum("user", "bot", "userbot", "unknown", name="category"),
            nullable=False,
        ),
        sa.Column("reasons", sa.JSON(), nullable=False),
        sa.Column("observations", sa.Integer(), nullable=False),
        sa.Column("behavioral_signals", sa.JSON(), nullable=False),
        sa.Column("official_bot", sa.Boolean(), nullable=True),
        sa.Column("analyzed_at", TIMESTAMP, nullable=False),
        sa.UniqueConstraint("account_id", "group_id", name="uq_analysis"),
    )
    op.create_index("ix_analysis_results_account_id", "analysis_results", ["account_id"])
    op.create_index("ix_analysis_results_group_id", "analysis_results", ["group_id"])

    op.create_table(
        "collection_runs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("group_id", sa.Integer(), _fk("telegram_groups.id"), nullable=False),
        sa.Column(
            "status",
            sa.Enum("running", "completed", "partial", "failed", "queued", name="runstatus"),
            nullable=False,
        ),
        sa.Column("started_at", TIMESTAMP, nullable=True),
        sa.Column("finished_at", TIMESTAMP, nullable=True),
        sa.Column("duration_seconds", sa.Float(), nullable=False),
        sa.Column("new_accounts", sa.Integer(), nullable=False),
        sa.Column("new_memberships", sa.Integer(), nullable=False),
        sa.Column("updated_accounts", sa.Integer(), nullable=False),
        sa.Column("new_records", sa.Integer(), nullable=False),
        sa.Column("updated_records", sa.Integer(), nullable=False),
        sa.Column("processed_messages", sa.Integer(), nullable=False),
        sa.Column("classifications", sa.Integer(), nullable=False),
        sa.Column("telegram_errors", sa.Integer(), nullable=False),
        sa.Column("flood_waits", sa.Integer(), nullable=False),
        sa.Column("error_message", sa.String(1000), nullable=True),
        sa.Column("manual_account_id", sa.Integer(), nullable=True),
        sa.Column("manual_group_id", sa.Integer(), nullable=True),
    )
    op.create_index("ix_collection_runs_group_id", "collection_runs", ["group_id"])
    op.create_index("ix_collection_runs_manual_account_id", "collection_runs", ["manual_account_id"])
    op.create_index("ix_collection_runs_manual_group_id", "collection_runs", ["manual_group_id"])


def downgrade() -> None:
    for table in (
        "collection_runs",
        "analysis_results",
        "memberships",
        "telegram_accounts",
        "group_access",
        "telegram_groups",
        "site_users",
    ):
        op.drop_table(table)
    bind = op.get_bind()
    for name in ("runstatus", "category", "userrole"):
        sa.Enum(name=name).drop(bind, checkfirst=True)