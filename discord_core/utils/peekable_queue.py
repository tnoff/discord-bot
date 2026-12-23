'''
An ``asyncio.Queue`` whose head can be read without taking it.

A queue of in-process results stores no time either, so its oldest wait is read the way a Redis list's is: the
poller watches the head (``queue_depth.HeadAges``). ``asyncio.Queue`` has no public peek.
'''
import asyncio


class PeekableQueue(asyncio.Queue):
    '''An ``asyncio.Queue`` with ``head()``.'''

    def head(self):
        '''The item the next ``get`` returns, or None when the queue is empty.'''
        return self._queue[0] if self._queue else None
