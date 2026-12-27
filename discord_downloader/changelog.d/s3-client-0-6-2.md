Pinned s3-client 0.6.2, which ends the span of a read of a missing object OK with `found` false instead of ERROR, so a cache miss no longer counts as a failed S3 call.
