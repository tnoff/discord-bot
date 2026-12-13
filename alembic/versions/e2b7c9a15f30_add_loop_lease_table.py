"""add loop lease table

Revision ID: e2b7c9a15f30
Revises: d1c8b4e6f7a2
Create Date: 2026-12-12 12:00:00.000000

The markov loop runs in the db pod (#1358). The pod has no Redis, so the replica
that runs a scan is chosen with an expiring row here instead.

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'e2b7c9a15f30'
down_revision: Union[str, Sequence[str], None] = 'd1c8b4e6f7a2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('loop_lease',
    sa.Column('name', sa.String(length=64), nullable=False),
    sa.Column('holder', sa.String(length=64), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.PrimaryKeyConstraint('name')
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table('loop_lease')
