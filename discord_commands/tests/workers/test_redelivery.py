from discord_core.types.command_args import COMMAND_ARGS

from discord_commands.workers.redelivery import RERUN, reruns


def test_every_rerun_command_is_a_real_command():
    '''A typo here would leave a command that is meant to be safe to repeat telling users it was interrupted.'''
    assert RERUN <= set(COMMAND_ARGS)


def test_a_command_that_changes_the_queue_is_not_repeated():
    for command in ('skip', 'play', 'remove', 'bump', 'clear', 'shuffle', 'random-play', 'playlist.item-add',
                    'playlist.create', 'playlist.queue'):
        assert not reruns(command), command


def test_a_command_that_sets_state_is_not_repeated():
    '''A repeat can arrive after the user has sent something newer, and would undo it.'''
    for command in ('markov.on', 'markov.off', 'join', 'stop', 'role.add', 'role.remove'):
        assert not reruns(command), command


def test_a_command_that_only_answers_is_repeated():
    for command in ('hello', 'roll', 'history', 'playlist.show', 'role.list'):
        assert reruns(command), command


def test_a_command_not_in_the_table_is_not_repeated():
    assert not reruns('a-command-added-later')
