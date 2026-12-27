'''
Evict a cached object a player found does not match the digest in its key.

A function over a broker rather than a method on it: the broker base class is at the limit of public
methods, and this reads three of its attributes and nothing else.
'''
import logging
from pathlib import Path
from tempfile import TemporaryDirectory

from s3_client import ObjectDigestMismatch, ObjectStorageException, key_digest
from s3_client.aio import get_file_async

from discord_broker.interfaces.broker_protocols import MediaBrokerBase, bucket_for_key
from discord_broker.workers.cache_manifest import delete_entry_objects, manifest_key_for_audio, read_manifest_at

logger = logging.getLogger(__name__)


async def evict_corrupt_object(broker: MediaBrokerBase, key: str) -> bool:
    '''
    Evict a cached object whose bytes a player found do not match the digest in its key.

    The report is a claim, not proof: a fetch can be cut short in transit, and a healthy song is
    not worth losing to that. So this reads the object itself, and evicts only if that read fails
    the digest check too. Returns True if the entry was removed.

    Nothing is done (False) for a key with no digest, one whose entry has no manifest naming it (already
    evicted, or replaced by another copy), or an object that cannot be read for any other reason, which
    proves nothing about its bytes.

    The manifest goes first, then the audio, then every guild's links: a manifest left pointing at a missing
    object would serve hits that cannot be played, where audio left without its manifest is only wasted space
    for the sweep to collect, and a link to nothing is never read.

    broker : The broker holding the db store and the bucket names
    key : The object key that failed the check
    '''
    manifest_key = manifest_key_for_audio(key)
    if not broker.video_cache or key_digest(key) is None or manifest_key is None:
        return False
    bucket = bucket_for_key(key, broker.bucket_name, broker.cache_bucket_name)
    manifest = await read_manifest_at(bucket, manifest_key)
    if manifest is None or manifest.audio_key != key:
        return False
    with TemporaryDirectory() as tmp_dir:
        try:
            await get_file_async(bucket, key, Path(tmp_dir) / Path(key).name)
        except ObjectDigestMismatch:
            pass
        except ObjectStorageException:
            logger.warning('Could not read %s to verify a corrupt report, leaving it', key, exc_info=True)
            return False
        else:
            logger.info('%s passed its digest check on re-read, leaving it', key)
            return False
    logger.warning('Evicting %s: its bytes do not match the digest in its key', key)
    await delete_entry_objects(bucket, key)
    await broker.video_cache.remove_links([key])
    return True
