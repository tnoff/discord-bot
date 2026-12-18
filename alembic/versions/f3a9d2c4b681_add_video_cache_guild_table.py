"""add video cache guild table

Revision ID: f3a9d2c4b681
Revises: e2b7c9a15f30
Create Date: 2026-12-18 12:00:00.000000

The video cache evicted globally, so one busy guild's plays pushed every other guild's entries
out (#1470). Each guild now links to the shared cached objects it used, and the limits apply per
guild. Existing rows have no link; a guild adopts one the next time it uses it, and the rest age
out under the old global limits.

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'f3a9d2c4b681'
down_revision: Union[str, Sequence[str], None] = 'e2b7c9a15f30'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('video_cache_guild',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('video_cache_id', sa.Integer(), nullable=False),
    sa.Column('guild_id', sa.BigInteger(), nullable=False),
    sa.Column('count', sa.Integer(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('last_iterated_at', sa.DateTime(timezone=True), nullable=True),
    sa.ForeignKeyConstraint(['video_cache_id'], ['video_cache.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('video_cache_id', 'guild_id', name='uq_video_cache_guild')
    )
    op.create_index(op.f('ix_video_cache_guild_video_cache_id'), 'video_cache_guild', ['video_cache_id'], unique=False)
    op.create_index(op.f('ix_video_cache_guild_guild_id'), 'video_cache_guild', ['guild_id'], unique=False)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(op.f('ix_video_cache_guild_guild_id'), table_name='video_cache_guild')
    op.drop_index(op.f('ix_video_cache_guild_video_cache_id'), table_name='video_cache_guild')
    op.drop_table('video_cache_guild')
