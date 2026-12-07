# Copyright (c) 2025 CTHINGS.CO
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import logging
import threading
from concurrent.futures import Future
from dataclasses import dataclass
from weakref import WeakSet

from gi.repository import GLib
from wirepas_gateway.dbus.dbus_client import BusClient
from wirepas_mesh_messaging import GatewayResultCode

from wsctrl.exceptions import SinkCtrlNoComms
from wsctrl.receive_queue import ReceiveQueue

logger = logging.getLogger(__name__)


class Nbor():
    def __init__(self, nbor_tuple, **kwargs):
        self._address = nbor_tuple[0]
        self._link_rel = nbor_tuple[1]
        self._norm_rssi = nbor_tuple[2]
        self._cost = nbor_tuple[3]
        self._channel = nbor_tuple[4]
        self._nbor_type = nbor_tuple[5]
        self._tx_power = nbor_tuple[6]
        self._rx_power = nbor_tuple[7]
        self._last_update = nbor_tuple[8]

    @property
    def address(self):
        return self._address

    @property
    def link_rel(self):
        return self._link_rel

    @property
    def norm_rssi(self):
        return self._norm_rssi

    @property
    def cost(self):
        return self._cost

    @property
    def channel(self):
        return self._channel

    @property
    def nbor_type(self):
        return self._nbor_type

    @property
    def tx_power(self):
        return self._tx_power

    @property
    def rx_power(self):
        return self._rx_power

    @property
    def last_update(self):
        return self._last_update


    def dump_info(self):
        logging.info(f"Address: {self.address} | Link_rel: {self.link_rel} | RSSI: {self.norm_rssi} | "
                     f"Cost: {self.cost} | Channel: {self.channel} | Type: {self.nbor_type} | "
                     f"TX_power: {self.tx_power} | RX_power: {self.rx_power} | Last_update: {self.last_update}")


@dataclass
class WirepasResponse:
    dst: int
    src: int
    src_ep: int
    dst_ep: int
    travel_time: int
    qos: int
    hop_count: int
    payload: bytes


class _Gateway(BusClient):
    """Own the D-Bus subscription and deliver each signal to its subscribers."""
    _instance = None
    _lock = threading.Lock()

    def __init__(self):
        self.clients = WeakSet()
        self._clients_lock = threading.Lock()
        super().__init__(c_extension=False)

    @classmethod
    def connect(cls, client):
        with cls._lock:
            if cls._instance is None:
                ready = Future()

                def receive():
                    context = GLib.MainContext.new()
                    context.push_thread_default()
                    try:
                        gateway = cls()
                        loop = GLib.MainLoop.new(context, False)
                        ready.set_result(gateway)
                        loop.run()
                    except Exception as error:
                        if not ready.done():
                            ready.set_exception(error)
                        else:
                            logger.exception("Sink receiver stopped")
                    finally:
                        context.pop_thread_default()

                threading.Thread(target=receive, name="wsctrl-dbus", daemon=True).start()
                cls._instance = ready.result()
            gateway = cls._instance
        client.bus = gateway.bus
        client.sink_manager = gateway.sink_manager
        with gateway._clients_lock:
            gateway.clients.add(client)

    def on_data_received(self, *args, **kwargs):
        self._dispatch("on_data_received", *args, **kwargs)

    def on_sink_connected(self, name):
        self._dispatch("on_sink_connected", name)

    def on_sink_disconnected(self, name):
        self._dispatch("on_sink_disconnected", name)

    def on_stack_started(self, name):
        self._dispatch("on_stack_started", name)

    def on_stack_stopped(self, name):
        self._dispatch("on_stack_stopped", name)

    def _dispatch(self, event, *args, **kwargs):
        with self._clients_lock:
            clients = tuple(self.clients)
        for client in clients:
            try:
                getattr(client, event)(*args, **kwargs)
            except Exception:
                logger.exception("Sink client failed to handle %s", event)


class SinkController(BusClient):
    MAX_HOP_LIMIT = 15
    DEFAULT_QOS = 0
    DEFAULT_DELAY_MS = 0

    def __init__(self, dst_addr, ep_src=1, ep_dst=1, qos=DEFAULT_QOS, initial_delay_ms=DEFAULT_DELAY_MS,
                 is_unack_csma_ca=False, hop_limit=MAX_HOP_LIMIT, pm=False, sink_ids=("sink0",),
                 ignored_ep_filter=None):
        self._dst_addr = dst_addr
        self._qos = qos
        self._initial_delay_ms = initial_delay_ms
        self._is_unack_csma_ca = is_unack_csma_ca
        self._hop_limit = hop_limit
        self._src_ep = ep_src
        self._dst_ep = ep_dst
        self._nbors = []
        self._pm = pm   # Promiscous Mode
        self._sink_id_set = {sink_ids} if isinstance(sink_ids, str) else set(sink_ids)

        self.ignore_ep_filter = set(ignored_ep_filter or ())
        self._responses = ReceiveQueue()
        self.loop = GLib.MainLoop()
        self.c_extension_thread = None
        _Gateway.connect(self)

    def _get_sink(self, sink_id):
        """Helper function to retrieve a sink by ID efficiently."""
        for sink in self.sink_manager.get_sinks():
            if sink.sink_id == sink_id:
                return sink
        return None

    def _available_sinks(self):
        sinks = [sink for sink in self.sink_manager.get_sinks() if sink.sink_id in self._sink_id_set]
        if not sinks:
            raise SinkCtrlNoComms("No selected sink is available")
        return sinks

    def _set_started(self, started):
        for sink in self._available_sinks():
            result = sink.write_config({"started": started})
            if result != GatewayResultCode.GW_RES_OK:
                raise SinkCtrlNoComms(f"Sink {sink.sink_id} rejected stack state change: {result}")

    def _send(self, payload_coded):
        for sink in self._available_sinks():
            result = sink.send_data(
                self._dst_addr, self._src_ep, self._dst_ep, self._qos,
                self._initial_delay_ms, payload_coded, self._is_unack_csma_ca,
                self._hop_limit,
            )
            if result != GatewayResultCode.GW_RES_OK:
                raise SinkCtrlNoComms(f"Sink {sink.sink_id} rejected send: {result}")

    def initialize_sink(self):
        try:
            self._set_started(True)
        except Exception as e:
            raise SinkCtrlNoComms(f"Bus error: {e}") from e

    def deinitialize_sink(self):
        try:
            self._set_started(False)
        except Exception as e:
            raise SinkCtrlNoComms(f"Bus error: {e}") from e

    def send(self, payload_coded):
        try:
            self._send(payload_coded)
        except Exception as e:
            raise SinkCtrlNoComms(f"Bus error: {e}") from e

    def on_data_received(
        self,
        sink_id,
        timestamp,
        src,
        dst,
        src_ep,
        dst_ep,
        travel_time,
        qos,
        hop_count,
        data,
    ):
        if sink_id not in self._sink_id_set or dst_ep in self.ignore_ep_filter:
            return
        if not self._pm:
            if src_ep != self.dst_ep or dst_ep != self.src_ep:
                return
            unicast = self._dst_addr is not None and (
                0 < self._dst_addr <= 0x7fffffff or 0x81000000 <= self._dst_addr <= 0xfffffffd)
            if unicast and src != self._dst_addr:
                return
        self._responses.put(WirepasResponse(dst, src, src_ep, dst_ep, travel_time, qos,
                                           hop_count, bytes(data)))

    def receive(self):
        return self._responses.get()

    async def async_receive(self):
        return await self._responses.async_get()

    @property
    def nbors(self) -> list:
        return self._nbors

    @property
    def src_ep(self):
        return self._src_ep

    @src_ep.setter
    def src_ep(self, value):
        self._src_ep = value

    @property
    def dst_ep(self):
        return self._dst_ep

    @dst_ep.setter
    def dst_ep(self, value):
        self._dst_ep = value

    @property
    def mtu(self) -> int:
        for sink_id in self._sink_id_set:
            sink = self._get_sink(sink_id)
            if sink:
                config, _ = sink.read_config()
                return config["max_mtu"]
        return None
