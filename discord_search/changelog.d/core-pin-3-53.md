Pinned discord-core to core-v3.53.0. The search workers call `WakeSignal.notify_quietly` directly, replacing the local `wake_hint` helper.
