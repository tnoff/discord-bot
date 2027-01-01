# Delete Messages

Have bot auto delete messages in a channel after a given amount of days.

There are no corresponding commands, this runs in the background in the `discord-dispatcher` pod. The
`delete_messages` section in the dispatcher's config turns it on: with no section, the loop does not run. It
reads each channel's history and schedules every message past its cutoff for deletion in the dispatcher's
durable delete schedule (Redis), and the dispatcher's delete sweeper, which runs in every replica, does the
deleting. A restart loses nothing: whatever was scheduled is still there afterwards, and a scan cut short is
redone on the next interval.

It used to run in the `discord-commands` pod. Remove `delete_messages` from that pod's `general.include` and
config (the keys are ignored there now), and add the section to the dispatcher's config.

The bot needs access to the channel (view, read history and manage messages). It needs no gateway intent, the
dispatcher reads history over REST.

Configure the channels in the dispatcher's config:

```yaml
---
delete_messages:
  loop_sleep_interval: 30 # Optional, seconds to sleep between each check (default 300)
  max_deletes_per_check: 25 # Optional, most messages scheduled per channel per check (default 25)
  discord_channels:
    - server_id: 123456789  # Discord Server ID (integer, unquoted)
      channel_id: 987654321  # Discord Channel ID (integer, unquoted)
      delete_after: 7  # Delete after X days (default 7)
```

Each check reads up to 100 messages older than the channel's cutoff. A channel with a large backlog (a newly
added channel with months of history) is worked down `max_deletes_per_check` messages per check, oldest of the
batch first, rather than all at once, which keeps the deletes under Discord's rate limit. Raising it drains a
backlog faster but earns more `429` retries.

The scan makes no Discord call of its own. It queues each channel's history read as a `fetch_history` item in the
guild's queue (LOW priority) and waits for the result, up to two minutes, so the read takes its turn behind the
guild's other requests like everything else, and the deletes it schedules are queued by the sweeper the same way.

With several dispatcher replicas only one scans per interval: a short Redis lock
(`discord_bot:dispatch:delete_messages_scan`) stops every replica fetching the same history. The lock is not
needed for correctness. Scheduling a message twice replaces its entry, and deleting one that is already gone
(404) counts as done.

Health: the `delete_message_check` heartbeat (see [metrics reference](../monitoring/metrics_reference.md)) is
published by the dispatcher.
