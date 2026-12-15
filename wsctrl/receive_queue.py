# SPDX-License-Identifier: Apache-2.0
"""Bounded mailbox shared by gateway callbacks and a client's event loop."""
import asyncio
import logging
from collections import deque
from threading import TIMEOUT_MAX, Condition

from wsctrl.exceptions import SinkCtrlNoComms

logger = logging.getLogger(__name__)


class ReceiveQueue:
    def __init__(self, capacity=256):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._items = deque(maxlen=capacity)
        self._condition = Condition()
        self._waiters = set()
        self._dropped = 0
        self._closed = False

    @property
    def dropped(self):
        with self._condition:
            return self._dropped

    def empty(self):
        with self._condition:
            return not self._items

    def put(self, item):
        warn = False
        with self._condition:
            if self._closed:
                return
            if len(self._items) == self._items.maxlen:
                self._dropped += 1
                warn = self._dropped == 1
            self._items.append(item)
            self._condition.notify()
            waiters, self._waiters = self._waiters, set()
        self._notify(waiters)
        if warn:
            logger.warning("Sink receive queue full, dropping oldest response (capacity %d)",
                           self._items.maxlen)

    def close(self):
        with self._condition:
            self._closed = True
            self._items.clear()
            self._condition.notify_all()
            waiters, self._waiters = self._waiters, set()
        self._notify(waiters)

    def _notify(self, waiters):
        for waiter in waiters:
            loop = waiter.get_loop()
            try:
                loop.call_soon_threadsafe(self._wake, waiter)
            except RuntimeError:
                if not loop.is_closed():
                    logger.exception("Could not wake a sink reader")

    @staticmethod
    def _wake(waiter):
        if not waiter.done():
            waiter.set_result(None)

    def get(self, timeout=None):
        if timeout is not None and not 0 <= timeout <= TIMEOUT_MAX:
            raise ValueError("timeout must be a nonnegative, finite wait in seconds")
        with self._condition:
            if not self._condition.wait_for(lambda: self._closed or self._items, timeout):
                raise TimeoutError("Timed out waiting for a sink response")
            if self._closed:
                raise SinkCtrlNoComms("Sink receiver closed")
            return self._items.popleft()

    async def async_get(self):
        while True:
            with self._condition:
                if self._closed:
                    raise SinkCtrlNoComms("Sink receiver closed")
                if self._items:
                    return self._items.popleft()
                waiter = asyncio.get_running_loop().create_future()
                self._waiters.add(waiter)
            try:
                await waiter
            finally:
                with self._condition:
                    self._waiters.discard(waiter)
