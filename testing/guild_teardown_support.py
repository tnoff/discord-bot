'''Helper the guild-teardown tests share.'''


async def tear_down(teardown, guild_id):
    '''Start a teardown and wait for it to finish.'''
    assert await teardown.submit(guild_id)
    await teardown.close()
