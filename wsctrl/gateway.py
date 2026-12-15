# SPDX-License-Identifier: Apache-2.0
"""Share one private D-Bus connection until its last controller goes away."""

import logging
import sys
import threading
from concurrent.futures import Future
from contextlib import ExitStack, closing
from functools import partial
from queue import Empty, SimpleQueue
from weakref import ref

from gi.repository import Gio, GLib
from pydbus.bus import Bus
from wirepas_gateway.dbus.sink_manager import DBUS_SINK_PREFIX, SinkManager

from wsctrl.exceptions import SinkCtrlNoComms

logger = logging.getLogger(__name__)


def _connect(cancel):
    address = Gio.dbus_address_get_for_bus_sync(Gio.BusType.SYSTEM, cancel)
    flags = (Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT
             | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION)
    return Bus(Gio.DBusConnection.new_for_address_sync(address, flags, None, cancel))


class _Subscription(ExitStack):
    """Release our ownership when SinkManager unsubscribes a removed sink."""

    unsubscribe = disconnect = ExitStack.close


class _SinkBus(Bus):
    """Scope every subscription to discovery, including the unretained bus monitor."""

    def __init__(self, gateway):
        super().__init__(gateway.bus.con)
        self._gateway = gateway
        self._active = set()

    def get(self, *args, **kwargs):
        # During hotplug no waiting constructor enforces the discovery timeout.
        # pydbus otherwise waits indefinitely for the new service to introspect.
        if self._gateway._hotplug.is_set():
            kwargs.setdefault("timeout", self._gateway._connect_timeout)
        return super().get(*args, **kwargs)

    def subscribe(self, *args, **kwargs):
        if kwargs.get("signal") == "NameOwnerChanged" and kwargs.get("signal_fired") is not None:
            kwargs["signal_fired"] = partial(self._gateway._on_hotplug, kwargs["signal_fired"])
        handle = _Subscription()
        handle.enter_context(super().subscribe(*args, **kwargs))
        self._active.add(handle)
        handle.callback(self._active.discard, handle)
        return handle

    def close(self):
        while self._active:
            self._active.pop().unsubscribe()


class Gateway:
    _instance = None
    _lock = threading.RLock()
    _connect_timeout = 10

    def __init__(self):
        self._clients = {}
        self._expired = SimpleQueue()
        self._sinks = ()
        self.bus = None
        self._close_lock = threading.Lock()
        self._close_requested = False
        self._ready = Future()
        self._hotplug = threading.Event()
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
            gateway._clients[key] = ref(client, partial(gateway._expire, key))

        # Discovery can block on D-Bus. All callers wait outside the registry lock.
        try:
            gateway._ready.result(timeout=cls._connect_timeout)
        except Exception as error:
            gateway.detach(client)
            if isinstance(error, TimeoutError):
                raise SinkCtrlNoComms("Timed out connecting to the Wirepas gateway") from error
            raise SinkCtrlNoComms(f"Cannot connect to the Wirepas gateway: {error}") from error

    def _expire(self, key, subscriber):
        # A global controller can die after Python clears its import hooks.
        # Waking GLib then can hang or raise "sys.meta_path is None". Leave
        # that last subscription and connection to process teardown.
        if sys.is_finalizing():
            return
        # GC can run inside a registry snapshot on any thread. Only notify
        # the owner here. SimpleQueue.put is reentrant on CPython.
        self._expired.put((key, subscriber))
        self._context.wakeup()

    def _reap_expired(self):
        while True:
            try:
                expired = self._expired.get_nowait()
            except Empty:
                return
            self._detach(*expired)

    def _detach(self, key, subscriber):
        with self._lock:
            if self._clients.get(key) is not subscriber:
                return
            del self._clients[key]
            if self._clients or Gateway._instance is not self:
                return
            Gateway._instance = None
            bus = self.bus
        self._stop.cancel()
        if bus is not None and (not self._ready.done() or self._hotplug.is_set()):
            # pydbus discovery calls do not take a Cancellable. Closing our
            # private connection interrupts a pending synchronous call.
            try:
                self._close_bus(bus, interrupt=True)
            except Exception:
                # The receiver can be stuck in Introspect until the connection
                # closes. Run the same cleanup off the timed-out caller's thread.
                logger.warning("Cannot interrupt Wirepas discovery", exc_info=True)
                try:
                    threading.Thread(target=self._close_bus, args=(bus,),
                                     name="wsctrl-close", daemon=True).start()
                except RuntimeError:
                    logger.exception("Cannot start Wirepas connection cleanup")
        self._context.wakeup()

    def _close_bus(self, bus, *, interrupt=False):
        # The receiver waits for an interrupt to be submitted, but a timed-out
        # caller must never wait for the receiver's synchronous close.
        if not self._close_lock.acquire(blocking=not interrupt):
            return
        try:
            if self._close_requested or bus.con.is_closed():
                return
            if interrupt:
                bus.con.close(None)
            else:
                self._finish_close(bus.con)
            # GIO may still report an open connection after accepting close().
            self._close_requested = True
        except Exception:
            if interrupt:
                raise
            logger.exception("Cannot close Wirepas connection")
        finally:
            self._close_lock.release()

    @staticmethod
    def _finish_close(connection):
        try:
            if connection.close_sync(None):
                return
        except Exception:
            logger.warning("Cannot close Wirepas connection synchronously", exc_info=True)
        if not connection.is_closed():
            connection.close(None)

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
                with self._lock:
                    if Gateway._instance is not self:
                        return
                    self.bus = bus
                self._listen(bus)
            finally:
                self._close_bus(bus)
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
        with closing(_SinkBus(self)) as subscriptions:
            self.sink_manager = SinkManager(
                bus=subscriptions,
                on_new_sink_cb=partial(self._sinks_changed, "on_sink_connected"),
                on_sink_removal_cb=partial(self._sinks_changed, "on_sink_disconnected"),
                on_stack_started=lambda name: self._dispatch("on_stack_started", name),
                on_stack_stopped=lambda name: self._dispatch("on_stack_stopped", name),
            )
            self._sinks_changed()
            with bus.subscribe(signal="MessageReceived", object="/com/wirepas/sink",
                               signal_fired=self._on_message):
                self._ready.set_result(None)
                while not self._stop.is_cancelled() and not bus.con.is_closed():
                    self._context.iteration(True)
                    self._reap_expired()

    def _on_hotplug(self, callback, sender, path, interface, signal, params):
        name, _, owner = params
        if not name.startswith(DBUS_SINK_PREFIX):
            return
        sink_id = name.removeprefix(DBUS_SINK_PREFIX)
        # A service that timed out during discovery was never added.
        if not owner and not any(sink.sink_id == sink_id for sink in self.sinks()):
            return
        # Advertise the pending call before checking for concurrent last-close.
        self._hotplug.set()
        try:
            if not self._stop.is_cancelled():
                callback(sender, path, interface, signal, params)
        except GLib.Error as error:
            if not self._stop.is_cancelled():
                logger.warning("Cannot discover Wirepas sink %s: %s", sink_id, error)
        finally:
            self._hotplug.clear()

    def _sinks_changed(self, event=None, name=None):
        # Only the GLib thread touches the live manager. Publish the new
        # snapshot before invoking hooks, which can themselves call send().
        sinks = tuple(self.sink_manager.get_sinks())
        with self._lock:
            self._sinks = sinks
        if event is not None:
            self._dispatch(event, name)

    def sinks(self):
        with self._lock:
            return self._sinks

    def _on_message(self, sender, path, interface, signal, params):
        name = self.sink_manager.get_sink_name(sender)
        if name is not None:
            timestamp, src, dst, src_ep, dst_ep, travel_time, qos, hops, data = params
            self._dispatch("_deliver_message", sink_id=name, timestamp=timestamp,
                           src=src, dst=dst, src_ep=src_ep, dst_ep=dst_ep,
                           travel_time=travel_time, qos=qos, hop_count=hops, data=bytes(data))

    def _dispatch(self, event, *args, **kwargs):
        with self._lock:
            subscribers = tuple(self._clients.values())
        for subscriber in subscribers:
            client = subscriber()
            if client is not None and not client._closed.is_set():
                try:
                    getattr(client, event)(*args, **kwargs)
                except Exception:
                    logger.exception("Sink client failed to handle %s", event)
