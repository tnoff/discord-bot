The manifest declares `s3_client.upload_file_async` (a finished download going to the queue bucket), observed by a test over the real client, and no longer ignores the `s3_client` scope (#1254).
