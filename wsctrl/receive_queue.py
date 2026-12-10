# SPDX-License-Identifier: Apache-2.0
"""Bounded mailbox shared by gateway callbacks and a client's event loop."""
import asyncio
from collections import deque
from threading import Condition


class ReceiveQueue:
    def __init__(self, capacity=256):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._items = deque(maxlen=capacity)
        self._condition = Condition()
        self._waiters = set()
        self._dropped = 0

    @property
    def dropped(self):
        with self._condition:
            return self._dropped

    def empty(self):
        with self._condition:
            return not self._items

    def put(self, item):
        with self._condition:
            if len(self._items) == self._items.maxlen:
                self._dropped += 1
            self._items.append(item)
            self._condition.notify()
            waiters, self._waiters = self._waiters, set()
        for waiter in waiters:
            loop = waiter.get_loop()
            try:
                loop.call_soon_threadsafe(self._wake, waiter)
            except RuntimeError:
                if not loop.is_closed():
                    raise

    @staticmethod
    def _wake(waiter):
        if not waiter.done():
            waiter.set_result(None)

    def get(self):
        with self._condition:
            self._condition.wait_for(lambda: bool(self._items))
            return self._items.popleft()

    async def async_get(self):
        while True:
            with self._condition:
                if self._items:
                    return self._items.popleft()
                waiter = asyncio.get_running_loop().create_future()
                self._waiters.add(waiter)
            try:
                await waiter
            finally:
                with self._condition:
                    self._waiters.discard(waiter)
