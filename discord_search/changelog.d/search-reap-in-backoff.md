Search: look for requests whose pod died before waiting out a 429 backoff window, so they are queued again during it rather than after it.
