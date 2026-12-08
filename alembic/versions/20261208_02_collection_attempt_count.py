"""Add collection attempt count.

Revision ID: 20261208_02
Revises: 20261204_01
Create Date: 2026-12-08
"""

import sqlalchemy as sa

from alembic import op

revision = "20261208_02"
down_revision = "20261204_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "collection_runs",
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
    )


def downgrade() -> None:
    op.drop_column("collection_runs", "attempt_count")
