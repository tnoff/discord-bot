"""add video cache link table

Revision ID: b8d3f1a47c52
Revises: a7c4e9d21b86
Create Date: 2026-12-27 12:00:00.000000

Each guild's use of a cached object, keyed by the object's own name rather than a `video_cache` row
(#1571). It sits beside `video_cache` and `video_cache_guild`, which keep serving until the broker has
moved to it; those two are dropped in a later migration.

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'b8d3f1a47c52'
down_revision: Union[str, Sequence[str], None] = 'a7c4e9d21b86'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('video_cache_link',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('guild_id', sa.BigInteger(), nullable=False),
    sa.Column('cache_key', sa.String(length=1024), nullable=False),
    sa.Column('size_bytes', sa.BigInteger(), nullable=True),
    sa.Column('count', sa.Integer(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('last_iterated_at', sa.DateTime(timezone=True), nullable=True),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('guild_id', 'cache_key', name='uq_video_cache_link')
    )
    op.create_index(op.f('ix_video_cache_link_guild_id'), 'video_cache_link', ['guild_id'], unique=False)
    op.create_index(op.f('ix_video_cache_link_cache_key'), 'video_cache_link', ['cache_key'], unique=False)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(op.f('ix_video_cache_link_cache_key'), table_name='video_cache_link')
    op.drop_index(op.f('ix_video_cache_link_guild_id'), table_name='video_cache_link')
    op.drop_table('video_cache_link')
