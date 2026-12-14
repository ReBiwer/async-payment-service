"""add webhook delivered at to payments

Revision ID: 6050502c5ad1
Revises: fc007835f2dc
Create Date: 2026-12-14 16:33:25.578432

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "6050502c5ad1"
down_revision: str | Sequence[str] | None = "fc007835f2dc"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "payments",
        sa.Column("webhook_delivered_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("payments", "webhook_delivered_at")
