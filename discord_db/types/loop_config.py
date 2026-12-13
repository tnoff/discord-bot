'''
The config the db pod's markov loop reads (docs/markov.md).
'''
from pydantic import BaseModel


class MarkovConfig(BaseModel):
    '''Markov chain configuration'''
    loop_sleep_interval: float = 300.0
    message_check_limit: int = 16
    history_retention_days: int = 365
