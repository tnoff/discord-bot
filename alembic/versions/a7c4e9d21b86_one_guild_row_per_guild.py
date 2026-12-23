"""one guild row and one analytics row per guild

Revision ID: a7c4e9d21b86
Revises: f3a9d2c4b681
Create Date: 2026-12-23 12:00:00.000000

Two first touches of a guild that raced each created a row, and the guild's play totals then split
across them (#1254). The unique indexes make the second create fail so the store can use the first.
Additive: an old pod running against it only meets an IntegrityError where it used to make a duplicate.
The live database has no duplicates (checked before this was written); a database that does has to
merge them before upgrading, or the index cannot be built.

"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = 'a7c4e9d21b86'
down_revision: Union[str, Sequence[str], None] = 'f3a9d2c4b681'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_index('uq_guild_server_id', 'guild', ['server_id'], unique=True)
    op.create_index('uq_server_video_analytics_guild_id', 'server_video_analytics', ['guild_id'], unique=True)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index('uq_server_video_analytics_guild_id', table_name='server_video_analytics')
    op.drop_index('uq_guild_server_id', table_name='guild')
