'''In-memory stand-in for the object-store calls the egress report and sweep make.'''
import json
from datetime import datetime, timezone

from discord_downloader.utils import egress_report


class FakeStatsBucket:
    '''
    Patches the S3 helpers ``egress_report`` calls (list, get, upload, delete) with a dict.

    The report and the sweep both read through ``egress_report``'s helpers, so one patch serves
    both.  ``objects`` maps key -> text; ``deleted`` records deletes in order.
    '''

    def __init__(self, mocker, bucket_name):
        self.bucket_name = bucket_name
        self.objects: dict[str, str] = {}
        self.deleted: list[str] = []
        mocker.patch.object(egress_report, 'list_objects_async', self.list)
        mocker.patch.object(egress_report, 'get_file_async', self.get)
        mocker.patch.object(egress_report, 'upload_file_async', self.upload)
        mocker.patch.object(egress_report, 'delete_file_async', self.delete)

    async def list(self, bucket, prefix):
        '''Objects whose key starts with ``prefix``.'''
        assert bucket == self.bucket_name
        return [{'key': key, 'last_modified': datetime.now(timezone.utc)}
                for key in sorted(self.objects) if key.startswith(prefix)]

    async def get(self, bucket, key, path):
        '''Write the object to ``path``.'''
        assert bucket == self.bucket_name
        path.write_text(self.objects[key], encoding='utf-8')
        return True

    async def upload(self, bucket, path, key):
        '''Store the file at ``path`` as ``key``.'''
        assert bucket == self.bucket_name
        self.objects[key] = path.read_text(encoding='utf-8')
        return True

    async def delete(self, bucket, key):
        '''Remove ``key``.'''
        assert bucket == self.bucket_name
        self.deleted.append(key)
        del self.objects[key]
        return True

    def add_raw(self, day, name, *entries):
        '''A raw stats object; entries: (exit, outcome, count).'''
        self.objects[f'egress-stats/{day}/{name}.jsonl'] = ''.join(
            json.dumps({'exit': e, 'outcome': o, 'count': c}) + '\n' for e, o, c in entries)

    def add_daily(self, day, *entries, folded=()):
        '''A rolled-up day; entries: (exit, outcome, count).'''
        lines = [json.dumps({'folded_keys': list(folded)})]
        lines += [json.dumps({'exit': e, 'outcome': o, 'count': c}) for e, o, c in entries]
        self.objects[f'daily/{day}.jsonl'] = '\n'.join(lines) + '\n'
