# Copyright (c) 2025 CTHINGS.CO
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass

from wirepas_mesh_messaging import GatewayResultCode

from wsctrl.exceptions import SinkCtrlNoComms
from wsctrl.gateway import Gateway
from wsctrl.receive_queue import ReceiveQueue

# The Wirepas group range divides the two ranges of individual node addresses.
GROUP_ADDRESS_MIN = 0x80000000
GROUP_ADDRESS_MAX = 0x80FFFFFF
MAX_UNICAST_ADDRESS = 0xFFFFFFFD


def _is_unicast(address):
    return (address is not None and 0 < address <= MAX_UNICAST_ADDRESS
            and not GROUP_ADDRESS_MIN <= address <= GROUP_ADDRESS_MAX)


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


class SinkController:
    """One filtered session on the process-wide Wirepas receiver.

    Override event hooks only with short, thread-safe handlers. They run on
    the shared GLib thread. Use close() to detach without stopping the radio.
    """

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
        self._pm = pm
        self._sink_id_set = {sink_ids} if isinstance(sink_ids, str) else set(sink_ids)

        self.ignore_ep_filter = set(ignored_ep_filter or ())
        self._responses = ReceiveQueue()
        self._closed = threading.Event()
        Gateway.attach(self)

    @property
    def bus(self):
        return self._gateway.bus

    @property
    def sink_manager(self):
        return self._gateway.sink_manager

    @property
    def dropped(self):
        """Number of responses discarded because this session's queue was full."""
        return self._responses.dropped

    def _receiver_stopped(self):
        self._closed.set()
        self._responses.close()

    def close(self):
        """Detach this controller. Other controllers and physical sinks stay active."""
        self._receiver_stopped()
        self._gateway.detach(self)

    def stop_dbus_client(self):
        self.close()

    def run(self):
        """Wait for this session to close, preserving the BusClient lifecycle hooks."""
        self.on_start_client()
        try:
            self._closed.wait()
        except KeyboardInterrupt:
            self.close()
        finally:
            self.on_stop_client()

    def on_start_client(self):
        pass

    def on_stop_client(self):
        pass

    def on_sink_connected(self, name):
        pass

    def on_sink_disconnected(self, name):
        pass

    def on_stack_started(self, name):
        pass

    def on_stack_stopped(self, name):
        pass

    def _available_sinks(self, *, required=True):
        if self._closed.is_set():
            raise SinkCtrlNoComms("Sink receiver closed")
        sinks = [sink for sink in self._gateway.sinks() if sink.sink_id in self._sink_id_set]
        if required and not sinks:
            raise SinkCtrlNoComms("No selected sink is available")
        return sinks

    def _set_started(self, started):
        failures = []
        for sink in self._available_sinks(required=started):
            try:
                result = sink.write_config({"started": started})
            except Exception as error:
                failures.append(f"{sink.sink_id}: {error}")
            else:
                if result != GatewayResultCode.GW_RES_OK:
                    failures.append(f"{sink.sink_id}: {result}")
        if failures:
            action = "start" if started else "stop"
            raise SinkCtrlNoComms(f"Failed to {action} sinks: " + "; ".join(failures))

    def initialize_sink(self):
        """Start all available selected sinks. Require at least one."""
        self._set_started(True)

    def deinitialize_sink(self):
        """Stop all available selected sinks, then report any failures."""
        self._set_started(False)

    def send(self, payload_coded):
        """Send via selected sinks. Stop at the first rejection or bus error."""
        for sink in self._available_sinks():
            try:
                result = sink.send_data(
                    self._dst_addr, self._src_ep, self._dst_ep, self._qos,
                    self._initial_delay_ms, payload_coded, self._is_unack_csma_ca,
                    self._hop_limit,
                )
            except Exception as error:
                raise SinkCtrlNoComms(f"Cannot send via {sink.sink_id}: {error}") from error
            if result != GatewayResultCode.GW_RES_OK:
                raise SinkCtrlNoComms(f"Sink {sink.sink_id} rejected send: {result}")

    def _accept(self, sink_id, src, src_ep, dst_ep):
        if self._closed.is_set() or sink_id not in self._sink_id_set or dst_ep in self.ignore_ep_filter:
            return False
        if self._pm:
            return True
        return (src_ep == self.dst_ep and dst_ep == self.src_ep
                and (not _is_unicast(self._dst_addr) or src == self._dst_addr))

    def _deliver_message(self, **fields):
        # Always enforce the subscriber's filters. Its callback may belong
        # to a different controller with its own destination and endpoints.
        if self._accept(fields["sink_id"], fields["src"], fields["src_ep"], fields["dst_ep"]):
            self.on_data_received(**fields)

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
        """Receive a raw frame. Override handle_response() for filtered responses."""
        # Direct and forwarded calls must also match this receiving controller.
        if not self._accept(sink_id, src, src_ep, dst_ep):
            return
        # Gateway callbacks share immutable bytes. Direct callers may supply a buffer.
        if not isinstance(data, bytes):
            data = bytes(data)
        self.handle_response(WirepasResponse(dst, src, src_ep, dst_ep, travel_time, qos,
                                             hop_count, data))

    def handle_response(self, response: WirepasResponse):
        """Handle a filtered response on the receiver thread. By default, queue it."""
        self._responses.put(response)

    def receive(self, timeout=None):
        """Wait for a response, raising TimeoutError after timeout seconds if given."""
        return self._responses.get(timeout)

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
    def mtu(self) -> int | None:
        for sink in self._available_sinks(required=False):
            try:
                config, _ = sink.read_config()
                return config["max_mtu"]
            except Exception as error:
                raise SinkCtrlNoComms(f"Cannot read MTU from {sink.sink_id}: {error}") from error
        return None
