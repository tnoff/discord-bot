The manifest no longer ignores the `s3_client` scope: this pod makes no object-store calls, so there is nothing of the library's to hide (#1254).
