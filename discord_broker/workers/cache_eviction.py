'''
Evicting from the video cache and sweeping up after it (#1571).

The db keeps only each guild's links to cached objects. Eviction is therefore two steps: the db drops each guild's
oldest links over its limits and says which keys it unlinked, then the broker deletes the objects no link names
any more and no queue or player holds. An object that is held keeps its place until a later sweep finds it
unlinked and free.

The sweep is the other half of the manifest design: a crash between the audio upload and the manifest, or a hold
that outlived its link, leaves objects no link will ever name. It lists the cache and deletes what has neither a
manifest nor a link, once it is older than a grace period that covers the gap between a promotion's manifest and
its link.
'''
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from s3_client import ObjectStorageException
from s3_client.aio import delete_file_async, list_objects_async

from discord_broker.workers.cache_manifest import (CACHE_KEY_PREFIX, MANIFEST_NAME, delete_entry_objects,
                                                   manifest_key_for_audio, read_manifest_at)

# 'main' is the one logger with an OTLP handler at INFO; __name__ loggers only reach root, which ships WARNING and up.
logger = logging.getLogger('main')

#: How old an object must be before the sweep may delete it for having no manifest or no link.
SWEEP_GRACE = timedelta(hours=1)


async def evict_unlinked(broker, audio_keys: list[str]) -> int:
    '''
    Delete the cached objects among `audio_keys` that no link names and nothing is using. Returns how many.

    broker : The broker holding the db store, the cache bucket and `can_evict_base`
    audio_keys : Keys whose links were just dropped
    '''
    if not audio_keys:
        return 0
    still_linked = set(await broker.video_cache.links_exist(audio_keys))
    removed = 0
    for key in audio_keys:
        if key not in still_linked and await _delete_if_free(broker, key):
            removed += 1
    return removed


async def _delete_if_free(broker, audio_key: str) -> bool:
    '''Delete one entry's objects unless a queue or player holds its URL. Errors are logged: the sweep retries.'''
    try:
        manifest_key = manifest_key_for_audio(audio_key)
        manifest = await read_manifest_at(broker.cache_bucket_name, manifest_key) if manifest_key else None
        if manifest is not None and not await broker.can_evict_base(manifest.url):
            return False
        await delete_entry_objects(broker.cache_bucket_name, audio_key)
    except ObjectStorageException:
        logger.warning('Could not delete the cached object %s, leaving it for the next sweep', audio_key, exc_info=True)
        return False
    return True


async def count_entries(broker) -> int:
    '''How many cached songs the cache bucket holds: the manifests under `cache/`.'''
    return sum(1 for item in await list_objects_async(broker.cache_bucket_name, CACHE_KEY_PREFIX)
               if item['key'].count('/') == 2 and item['key'].endswith(f'/{MANIFEST_NAME}'))


async def sweep_cache(broker, now: datetime | None = None) -> int:
    '''
    Delete cached objects that nothing will ever evict. Returns how many entries it removed.

    Per entry prefix: audio with no manifest, and audio or a manifest that no link names, once older than the grace
    period. A prefix with a linked audio object is healthy and is left alone. Keys outside an entry prefix (flat
    keys from before the manifest) are not this sweep's to judge.

    broker : The broker holding the db store, the cache bucket and `can_evict_base`
    now : The time to measure age against, for tests
    '''
    now = now or datetime.now(timezone.utc)
    entries: dict[str, dict] = defaultdict(lambda: {'audio': [], 'manifest': None})
    for item in await list_objects_async(broker.cache_bucket_name, CACHE_KEY_PREFIX):
        parts = item['key'].split('/')
        if len(parts) != 3:
            continue
        slot = entries[parts[1]]
        if parts[2] == MANIFEST_NAME:
            slot['manifest'] = item
        else:
            slot['audio'].append(item)
    audio_keys = [item['key'] for slot in entries.values() for item in slot['audio']]
    linked = set(await broker.video_cache.links_exist(audio_keys)) if audio_keys else set()
    removed = 0
    for slot in entries.values():
        if any(item['key'] in linked for item in slot['audio']):
            continue
        objects = slot['audio'] + ([slot['manifest']] if slot['manifest'] else [])
        if not objects or any(_age(item, now) < SWEEP_GRACE for item in objects):
            continue
        if slot['manifest'] is None:
            for item in slot['audio']:
                await _delete_object(broker, item['key'])
            removed += 1
        elif slot['audio']:
            removed += await _delete_if_free(broker, slot['audio'][0]['key'])
        else:
            await _delete_object(broker, slot['manifest']['key'])
            removed += 1
    return removed


async def _delete_object(broker, key: str) -> None:
    '''Delete one object, logging a failure: the next sweep finds it again.'''
    try:
        await delete_file_async(broker.cache_bucket_name, key)
    except ObjectStorageException:
        logger.warning('Could not delete the orphaned cache object %s', key, exc_info=True)


def _age(item: dict, now: datetime) -> timedelta:
    '''How long ago an object was last written; an object with no time is treated as brand new.'''
    modified = item.get('last_modified')
    if not isinstance(modified, datetime):
        return timedelta(0)
    if modified.tzinfo is None:
        modified = modified.replace(tzinfo=timezone.utc)
    return now - modified
