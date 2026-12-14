# SPDX-License-Identifier: Apache-2.0
"""Share one private D-Bus connection until its last controller goes away."""

import logging
import threading
from concurrent.futures import Future
from contextlib import closing
from functools import partial
from types import SimpleNamespace
from weakref import ref

from gi.repository import Gio, GLib
from pydbus.bus import Bus
from wirepas_gateway.dbus.sink_manager import SinkManager

from wsctrl.exceptions import SinkCtrlNoComms

logger = logging.getLogger(__name__)


def _connect(cancel):
    address = Gio.dbus_address_get_for_bus_sync(Gio.BusType.SYSTEM, cancel)
    flags = (Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT
             | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION)
    return Bus(Gio.DBusConnection.new_for_address_sync(address, flags, None, cancel))


class _SinkSubscriptions:
    """Track SinkManager subscriptions, including its unretained bus monitor."""

    def __init__(self, bus):
        self.get = bus.get
        self._bus = bus
        self._active = set()

    def subscribe(self, **kwargs):
        handle = self._bus.subscribe(**kwargs)
        self._active.add(handle)

        def unsubscribe():
            self._active.discard(handle)
            handle.unsubscribe()

        return SimpleNamespace(unsubscribe=unsubscribe)

    def close(self):
        while self._active:
            self._active.pop().unsubscribe()


class Gateway:
    _instance = None
    _lock = threading.RLock()
    _connect_timeout = 10

    def __init__(self):
        self._clients = {}
        self._ready = Future()
        self._context = GLib.MainContext.new()
        self._stop = Gio.Cancellable()

    @classmethod
    def attach(cls, client):
        with cls._lock:
            gateway = cls._instance
            if gateway is None or (gateway._ready.done() and gateway.bus.con.is_closed()):
                gateway = cls()
                threading.Thread(target=gateway._run, name="wsctrl-dbus", daemon=True).start()
                cls._instance = gateway
            client._gateway = gateway
            # Subclasses can be unhashable or compare equal. Each instance
            # still needs its own subscription.
            key = id(client)
            gateway._clients[key] = ref(client, partial(gateway._detach, key))

        # Discovery can block on D-Bus. All callers wait outside the registry lock.
        try:
            gateway._ready.result(timeout=cls._connect_timeout)
        except Exception as error:
            gateway.detach(client)
            if isinstance(error, TimeoutError):
                raise SinkCtrlNoComms("Timed out connecting to the Wirepas gateway") from error
            raise SinkCtrlNoComms(f"Cannot connect to the Wirepas gateway: {error}") from error

    def _detach(self, key, subscriber):
        with self._lock:
            if self._clients.get(key) is not subscriber:
                return
            del self._clients[key]
            if self._clients or Gateway._instance is not self:
                return
            Gateway._instance = None
        self._stop.cancel()
        self._context.wakeup()

    def detach(self, client):
        with self._lock:
            subscriber = self._clients.get(id(client))
        if subscriber is not None:
            self._detach(id(client), subscriber)

    def _run(self):
        failure = None
        self._context.push_thread_default()
        try:
            bus = _connect(self._stop)
            try:
                if self._stop.is_cancelled():
                    return
                self.bus = bus
                self._listen(bus)
            finally:
                if not bus.con.is_closed():
                    bus.con.close_sync(None)
        except Exception as error:
            failure = error
            if self._ready.done() and not self._stop.is_cancelled():
                logger.exception("Wirepas receiver stopped")
        finally:
            # GIO defers release of signal callback references to this context.
            # Drain them before dropping the only thread that can dispatch them.
            while self._context.iteration(False):
                pass
            self._context.pop_thread_default()
            with self._lock:
                if Gateway._instance is self:
                    Gateway._instance = None
                clients, self._clients = self._clients, {}
            # A caller retrying failed discovery must see a fresh receiver.
            if not self._ready.done():
                self._ready.set_exception(failure or SinkCtrlNoComms("Receiver stopped"))
            for subscriber in clients.values():
                client = subscriber()
                if client is not None:
                    client._receiver_stopped()

    def _listen(self, bus):
        with closing(_SinkSubscriptions(bus)) as subscriptions:
            self.sink_manager = SinkManager(
                bus=subscriptions,
                on_new_sink_cb=lambda name: self._dispatch("on_sink_connected", name),
                on_sink_removal_cb=lambda name: self._dispatch("on_sink_disconnected", name),
                on_stack_started=lambda name: self._dispatch("on_stack_started", name),
                on_stack_stopped=lambda name: self._dispatch("on_stack_stopped", name),
            )
            with bus.subscribe(signal="MessageReceived", object="/com/wirepas/sink",
                               signal_fired=self._on_message):
                self._ready.set_result(None)
                while not self._stop.is_cancelled() and not bus.con.is_closed():
                    self._context.iteration(True)

    def _on_message(self, sender, path, interface, signal, params):
        name = self.sink_manager.get_sink_name(sender)
        if name is not None:
            timestamp, src, dst, src_ep, dst_ep, travel_time, qos, hops, data = params
            self._dispatch("on_data_received", sink_id=name, timestamp=timestamp,
                           src=src, dst=dst, src_ep=src_ep, dst_ep=dst_ep,
                           travel_time=travel_time, qos=qos, hop_count=hops, data=bytes(data))

    def _dispatch(self, event, *args, **kwargs):
        with self._lock:
            subscribers = tuple(self._clients.values())
        for subscriber in subscribers:
            client = subscriber()
            if client is not None and not client._closed.is_set():
                try:
                    if (event == "on_data_received" and client.ignore_ep_filter
                            and kwargs["dst_ep"] in client.ignore_ep_filter):
                        continue
                    getattr(client, event)(*args, **kwargs)
                except Exception:
                    logger.exception("Sink client failed to handle %s", event)
