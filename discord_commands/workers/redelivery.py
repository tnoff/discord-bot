'''
What happens when a command is claimed a second time (#1427).

The command queue is at-least-once: a pod that dies after a handler did its work but before the
ack leaves the command to be claimed again. The executor records that a command *started* just before
it runs it, so a claim that finds the mark knows it is a repeat, and asks this table whether a repeat
is safe:

- ``RERUN``: the command only reads, or sets state that setting twice leaves unchanged. It runs again.
- everything else: running it again would change the outcome (``skip`` skips a second track, ``play``
  queues twice, a playlist write answers "already exists"). It is not run; the user is told it was
  interrupted and should be sent again.

A command that is not in the table is not repeated, so a new command is safe until someone decides
otherwise.
'''

RERUN = frozenset({
    # Answer the user and change nothing.
    'hello', 'roll', 'meta', 'urban', 'markov.speak', 'markov.list-channels', 'playlist.list',
    'playlist.show', 'history', 'music-stats', 'role.list', 'role.users', 'role.available',
    # Set state to a value, so setting it again is the same.
    'markov.on', 'markov.off', 'join', 'stop', 'role.add', 'role.remove',
})

INTERRUPTED_MESSAGE = 'The bot restarted while it was running your command. Please send it again.'


def reruns(command: str) -> bool:
    '''Whether a command that was already started may run again.'''
    return command in RERUN
