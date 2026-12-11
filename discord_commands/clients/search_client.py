from re import match

YOUTUBE_VIDEO_REGEX = r'^https://(www\.)?youtu(\.)?be(\.com)?/(watch\?v=)?(?P<video_id>[a-zA-Z0-9_-]{11})'
YOUTUBE_SHORT_REGEX = r'^https://(www\.)?youtube\.com/shorts/(?P<video_id>[a-zA-Z0-9_-]{11})'


def check_youtube_video(search: str) -> bool:
    '''
    Check if search is a youtube video
    '''
    youtube_short_match = match(YOUTUBE_SHORT_REGEX, search)
    youtube_video_match = match(YOUTUBE_VIDEO_REGEX, search)
    return youtube_short_match or youtube_video_match
