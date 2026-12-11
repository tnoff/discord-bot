# Delete Messages Cog

Have bot auto delete messages in a channel after a given amount of days.

There are no corresponding commands used, this will run in the background, in the `discord-commands` pod: it needs `general.include.delete_messages` and the `delete_messages` section in that pod's config. History is read and messages deleted through the dispatcher.


Make sure to include the bot in the config, and have set the messages intent:
```
---
include:
  delete_messages: true
intents:
  - messages
```

Then configure the channels

```yaml
---
delete_messages:
  loop_sleep_interval: 30 # Optional, seconds to sleep between each check
  max_deletes_per_check: 25 # Optional, most messages deleted per channel per check (default 25)
  discord_channels:
    - server_id: 123456789  # Discord Server ID (integer, unquoted)
      channel_id: 987654321  # Discord Channel ID (integer, unquoted)
      delete_after: 7  # Delete after X days
```

Messages are deleted oldest first. A channel with a large backlog (a newly added channel with months of
history) is worked down `max_deletes_per_check` messages per check rather than all at once, which keeps
the deletes under Discord's rate limit and the dispatcher's Redis queue short. Raising it drains a backlog
faster but earns more `429` retries.
