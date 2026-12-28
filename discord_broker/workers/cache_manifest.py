'''
The video cache's manifest: how a cached song is found by its URL alone (#1571).

A cached song is two objects under one prefix in the cache bucket, `cache/{h}/`, where `h` is the first 16 hex of
the SHA-256 of the song's URL:

    cache/{h}/{extractor}.{id}.sha256-{digest}.{ext}     the audio, its digest checked on every read
    cache/{h}/manifest.json                              what the db row used to supply, and the audio's key

A hit is one GET of the manifest: no db, no listing. The manifest is written last, with `if_none_match='*'`, so it
is the commit marker: audio without one is an unfinished promotion, and of two promotions racing for a URL the
second gets a 412 and keeps nothing. These are plain functions over the bucket, the same shape as corrupt_object.py.
'''
import hashlib
import logging
from pathlib import Path

from pydantic import BaseModel, ValidationError
from s3_client import ObjectStorageException, PreconditionFailed
from s3_client.aio import delete_file_async, get_bytes_async, put_bytes_async

from discord_core.types.media_download import MediaDownload
from discord_core.types.media_request import MediaRequest

# 'main' is the one logger with an OTLP handler at INFO; __name__ loggers only reach root, which ships WARNING and up.
logger = logging.getLogger('main')

CACHE_KEY_PREFIX = 'cache/'
MANIFEST_NAME = 'manifest.json'
URL_HASH_LENGTH = 16


class CacheManifest(BaseModel):
    '''One cached song: where its audio is, and the metadata a hit hands back.'''
    url: str
    audio_key: str
    video_id: str | None = None
    extractor: str | None = None
    title: str | None = None
    uploader: str | None = None
    duration: int | None = None
    file_size_bytes: int | None = None

    @classmethod
    def from_download(cls, download: MediaDownload, audio_key: str) -> 'CacheManifest':
        '''The manifest of a finished download whose audio now sits at `audio_key`.'''
        return cls(url=str(download.webpage_url), audio_key=audio_key, video_id=download.id,
                   extractor=download.extractor, title=download.title, uploader=download.uploader,
                   duration=download.duration, file_size_bytes=download.file_size_bytes)

    def to_download(self, media_request: MediaRequest) -> MediaDownload:
        '''A cache hit for `media_request`, built the way a catalog row used to be.'''
        download = MediaDownload(Path(self.audio_key), {
            'id': self.video_id, 'title': self.title, 'uploader': self.uploader, 'duration': self.duration,
            'extractor': self.extractor, 'webpage_url': self.url}, media_request, cache_hit=True)
        download.file_size_bytes = self.file_size_bytes
        return download


def entry_prefix(url: str) -> str:
    '''The prefix every object of one URL's cache entry lives under, with its trailing slash.'''
    return f'{CACHE_KEY_PREFIX}{hashlib.sha256(url.encode("utf-8")).hexdigest()[:URL_HASH_LENGTH]}/'


def audio_key_for(url: str, file_name: str) -> str:
    '''Where the audio named `file_name` goes in the entry for `url`.'''
    return f'{entry_prefix(url)}{file_name}'


def manifest_key(url: str) -> str:
    '''The manifest's key for a URL.'''
    return f'{entry_prefix(url)}{MANIFEST_NAME}'


def manifest_key_for_audio(audio_key: str) -> str | None:
    '''The manifest beside an audio key, or None for a key that is not in an entry prefix (a flat key from before).'''
    parts = str(audio_key).split('/')
    if len(parts) != 3 or parts[0] + '/' != CACHE_KEY_PREFIX or not parts[2]:
        return None
    return f'{parts[0]}/{parts[1]}/{MANIFEST_NAME}'


async def read_manifest_at(bucket: str, key: str) -> CacheManifest | None:
    '''
    The manifest at `key`, or None when there is none, or it cannot be read.

    Only a 404 is an ordinary miss. Anything else (the store down, bytes that are not a manifest) is logged and
    also answers None: a lookup that fails is a miss and a re-download, not a failed request.
    '''
    try:
        raw = await get_bytes_async(bucket, key)
        return CacheManifest.model_validate_json(raw)
    except ObjectStorageException as exc:
        if exc.status != 404:
            logger.warning('Could not read the cache manifest %s', key, exc_info=True)
        return None
    except ValidationError:
        logger.warning('The cache manifest %s is not a manifest, ignoring it', key, exc_info=True)
        return None


async def read_manifest(bucket: str, url: str) -> CacheManifest | None:
    '''The manifest for a URL, or None.'''
    return await read_manifest_at(bucket, manifest_key(url))


async def write_manifest(bucket: str, manifest: CacheManifest) -> bool:
    '''
    Commit a manifest if the URL has none. True when this call created it, False when another promotion got there
    first (the 412), in which case nothing was written.
    '''
    try:
        await put_bytes_async(bucket, manifest_key(manifest.url), manifest.model_dump_json().encode('utf-8'),
                              content_type='application/json', if_none_match='*')
    except PreconditionFailed:
        return False
    return True


async def delete_entry_objects(bucket: str, audio_key: str) -> None:
    '''Delete an entry's manifest, then its audio, in that order: a manifest never points at a missing object.'''
    manifest = manifest_key_for_audio(audio_key)
    if manifest:
        await delete_file_async(bucket, manifest)
    await delete_file_async(bucket, audio_key)
