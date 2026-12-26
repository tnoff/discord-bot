'''
The search pod and the downloader pod publish on the same `queue_depth` gauge, so what keeps their series apart is a
property of BOTH, and it is pinned here, where both pods may be imported, and not in either pod's own tests.
'''
from discord_downloader.workers.download_metrics import DownloadMetrics
from discord_search.workers.search_metrics import SearchMetrics


def test_search_series_stay_distinct_from_the_downloader_series():
    '''Two pods under one `queue` would sum their queues into a single meaningless number.'''
    assert SearchMetrics.QUEUE_NAME != DownloadMetrics.QUEUE_NAME
