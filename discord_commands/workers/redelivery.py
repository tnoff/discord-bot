'''
What happens when a command is claimed a second time (#1427).

The command queue is at-least-once: a pod that dies after a handler did its work but before the
ack leaves the command to be claimed again. The executor records that a command *started* just before
it runs it, so a claim that finds the mark knows it is a repeat, and asks this table whether a repeat
is safe:

- ``RERUN``: the command only reads and answers. It runs again, and a late answer does no harm.
- everything else: it is not run, and the user is told it was interrupted and should be sent again.
  That covers what changes the outcome when repeated (``skip`` skips a second track, ``play`` queues
  twice, a playlist write answers "already exists"), and also commands that set state to a value
  (``markov.on``, ``join``, ``stop``, ``role.add``), which look safe to repeat and are not: a pod that
  was SIGKILLed leaves its command on the dead worker's list until the lease lapses, so it can come
  back a minute or more later, after the user has sent something newer. Running the stale one would
  undo that (a ``stop`` that stops the session the user has just started). Sent again, the command
  is a new one, in its place in the queue.

A command that is not in the table is not repeated, so a new command is safe until someone decides
otherwise.
'''

RERUN = frozenset({
    # Answer the user and change nothing.
    'hello', 'roll', 'meta', 'urban', 'markov.speak', 'markov.list-channels', 'playlist.list',
    'playlist.show', 'history', 'music-stats', 'role.list', 'role.users', 'role.available',
})

INTERRUPTED_MESSAGE = 'The bot restarted while it was running your command. Please send it again.'


def reruns(command: str) -> bool:
    '''Whether a command that was already started may run again.'''
    return command in RERUN
