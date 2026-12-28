import pytest
from sqlalchemy import select

from discord_db.database import Playlist, PlaylistItem

from testing.db_helpers import fake_engine, async_mock_session  #pylint:disable=unused-import


@pytest.mark.asyncio
async def test_playlist_rows_get_a_created_at_without_being_given_one(fake_engine):  #pylint:disable=redefined-outer-name
    '''Inserting a Playlist or PlaylistItem stamps created_at.

    No construction site ever passed it and the column carried no default, so
    every row in both tables had NULL here -- which is what made every
    `ORDER BY created_at` over them return heap order.
    '''
    async with async_mock_session(fake_engine) as session:
        playlist = Playlist(name='stamped', server_id=1, is_history=False)
        session.add(playlist)
        await session.commit()
        item = PlaylistItem(title='t', video_url='u', uploader='up', playlist_id=playlist.id)
        session.add(item)
        await session.commit()

    async with async_mock_session(fake_engine) as session:
        stored_playlist = (await session.execute(select(Playlist))).scalars().first()
        stored_item = (await session.execute(select(PlaylistItem))).scalars().first()
    assert stored_playlist.created_at is not None
    assert stored_item.created_at is not None
