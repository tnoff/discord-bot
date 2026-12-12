'''
The config the pod's markov loop reads (docs/markov.md).
'''
from pydantic import BaseModel, Field


class MarkovConfig(BaseModel):
    '''Markov chain configuration'''
    loop_sleep_interval: float = 300.0
    message_check_limit: int = 16
    history_retention_days: int = 365
    # Read by the markov commands as well (markov.server_reject_list).
    server_reject_list: list[int] = Field(default_factory=list)
