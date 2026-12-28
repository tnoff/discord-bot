"""drop video cache catalog tables

Revision ID: d4a8c1e6b937
Revises: b8d3f1a47c52
Create Date: 2026-12-27 18:00:00.000000

The broker finds a cached song by its manifest in the cache bucket, and the db keeps only each guild's links to
the objects (`video_cache_link`, b8d3f1a47c52). Nothing reads or writes `video_cache` or `video_cache_guild`
any more (#1571). The rows described objects that were deleted when the cache was flushed for that change, so
the downgrade recreates the tables empty.

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# Safe once the release that retired the db API's /v2 (core 3.96.0) has fully rolled: that release no longer serves
# the catalog routes or reads either table, so no running pod touches them, and the broker has used manifests since
# 3.14.31. Roll this release only after that one, and set discord-db's strategy to Recreate for it.
CONTRACT_STEP = 'no running pod reads video_cache or video_cache_guild once the /v2 retirement release has rolled'

# revision identifiers, used by Alembic.
revision: str = 'd4a8c1e6b937'
down_revision: Union[str, Sequence[str], None] = 'b8d3f1a47c52'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.drop_index(op.f('ix_video_cache_guild_guild_id'), table_name='video_cache_guild')
    op.drop_index(op.f('ix_video_cache_guild_video_cache_id'), table_name='video_cache_guild')
    op.drop_table('video_cache_guild')
    op.drop_table('video_cache')


def downgrade() -> None:
    """Downgrade schema."""
    op.create_table('video_cache',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('video_id', sa.String(length=32), nullable=True),
    sa.Column('video_url', sa.String(length=256), nullable=True),
    sa.Column('title', sa.String(length=1024), nullable=True),
    sa.Column('uploader', sa.String(length=1024), nullable=True),
    sa.Column('duration', sa.Integer(), nullable=True),
    sa.Column('extractor', sa.String(length=256), nullable=True),
    sa.Column('last_iterated_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('count', sa.Integer(), nullable=True),
    sa.Column('ready_for_deletion', sa.Boolean(), nullable=True),
    sa.Column('file_size_bytes', sa.Integer(), nullable=True),
    sa.Column('base_path', sa.String(length=2048), nullable=True),
    sa.Column('storage_type', sa.String(length=16), nullable=True),
    sa.PrimaryKeyConstraint('id')
    )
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
