# SPDX-License-Identifier: Apache-2.0
import asyncio
import unittest
from unittest.mock import Mock, patch

from wirepas_mesh_messaging import GatewayResultCode

from wsctrl.exceptions import SinkCtrlNoComms
from wsctrl.receive_queue import ReceiveQueue
from wsctrl.sink_ctrl import SinkController


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_wakeup_does_not_strand_the_next_loop(self):
        broken = Mock()
        broken.get_loop.return_value.is_closed.return_value = False
        broken.get_loop.return_value.call_soon_threadsafe.side_effect = RuntimeError("unavailable")
        live = asyncio.get_running_loop().create_future()
        with self.assertLogs("wsctrl.receive_queue", "ERROR"):
            await asyncio.to_thread(ReceiveQueue()._notify, [broken, live])
        await asyncio.wait_for(live, 1)

    async def test_cancelled_reader_and_overflow(self):
        queue = await asyncio.to_thread(ReceiveQueue, 2)
        reader = asyncio.create_task(queue.async_get())
        await asyncio.sleep(0)
        reader.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await reader
        with self.assertLogs("wsctrl.receive_queue", "WARNING") as logs:
            for item in range(4):
                await asyncio.to_thread(queue.put, item)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(await queue.async_get(), 2)
        self.assertEqual(await asyncio.to_thread(queue.get), 3)
        self.assertEqual(queue.dropped, 2)
        self.assertTrue(queue.empty())

    async def test_close_releases_all_readers(self):
        queue = ReceiveQueue()
        readers = [asyncio.create_task(read()) for read in (
            queue.async_get, queue.async_get, lambda: asyncio.to_thread(queue.get))]
        await asyncio.sleep(0)
        await asyncio.to_thread(queue.close)
        queue.put("late")
        for reader in readers:
            with self.assertRaises(SinkCtrlNoComms):
                await asyncio.wait_for(reader, 2)
        self.assertTrue(queue.empty())


class ControllerTests(unittest.IsolatedAsyncioTestCase):
    def controller(self, dst_addr=22, *, sinks=(), **kwargs):
        gateway = Mock()
        gateway.sinks.return_value = sinks
        with patch("wsctrl.sink_ctrl.Gateway.attach", lambda client: setattr(client, "_gateway", gateway)):
            controller = SinkController(dst_addr, ep_src=70, ep_dst=84, **kwargs)
        self.addCleanup(controller.close)
        return controller

    @staticmethod
    def deliver(client, src, data=b"ok", *, sink="sink0", src_ep=84, dst_ep=70):
        client.on_data_received(sink, 0, src, 1, src_ep, dst_ep, 0, 0, 1, data)

    async def test_unicast_and_reserved_address_boundaries(self):
        for addr in (1, 0x7FFFFFFF, 0x81000000, 0xFFFFFFFD):
            with self.subTest(addr=addr):
                client = self.controller(addr, sink_ids="sink0")
                self.deliver(client, 23, b"wrong source")
                self.deliver(client, addr, b"wrong sink", sink="sink1")
                self.deliver(client, addr, b"wrong source endpoint", src_ep=1)
                self.deliver(client, addr, b"wrong destination endpoint", dst_ep=1)
                payload = bytearray(b"ok")
                self.deliver(client, addr, payload)
                payload.clear()
                frame = await asyncio.wait_for(client.async_receive(), 1)
                self.assertEqual(frame.payload, b"ok")
        for addr in (None, 0, 0x80000000, 0x80FFFFFF, 0xFFFFFFFE, 0xFFFFFFFF):
            with self.subTest(addr=addr):
                client = self.controller(addr)
                self.deliver(client, 23)
                frame = await asyncio.wait_for(client.async_receive(), 1)
                self.assertEqual(frame.src, 23)

    async def test_ignored_endpoint_and_promiscuous_mode(self):
        for pm in (False, True):
            client = self.controller(pm=pm, ignored_ep_filter=[70])
            self.deliver(client, 22, b"ignored")
            self.deliver(client, 22, b"wrong sink", sink="other", dst_ep=71)
            client.src_ep = 71
            self.deliver(client, 23 if pm else 22, dst_ep=71, src_ep=1 if pm else 84)
            self.assertEqual((await asyncio.wait_for(client.async_receive(), 1)).payload, b"ok")

    def test_missing_sink_and_rejections(self):
        other = Mock(sink_id="other")
        client = self.controller(sinks=[other])
        with self.assertRaisesRegex(SinkCtrlNoComms, "No selected sink"):
            client.send(b"test")
        with self.assertRaisesRegex(SinkCtrlNoComms, "No selected sink"):
            client.initialize_sink()
        client.deinitialize_sink()
        other.write_config.assert_not_called()
        other.send_data.assert_not_called()
        for code in (GatewayResultCode.GW_RES_INVALID_PARAM, None):
            sink = Mock(sink_id="sink0")
            sink.send_data.return_value = sink.write_config.return_value = code
            client = self.controller(sinks=[sink])
            with self.assertRaisesRegex(SinkCtrlNoComms, "sink0"):
                client.send(b"test")
            with self.assertRaisesRegex(SinkCtrlNoComms, "sink0"):
                client.initialize_sink()
            sink.send_data.side_effect = OSError("disconnected")
            with self.assertRaisesRegex(SinkCtrlNoComms, "sink0.*disconnected"):
                client.send(b"test")

    def test_receive_timeout_keeps_the_session_open(self):
        client = self.controller()
        for invalid in (-1, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                client.receive(timeout=invalid)
        with self.assertRaises(TimeoutError):
            client.receive(timeout=.01)
        self.deliver(client, 22)
        self.assertEqual(client.receive(timeout=0).payload, b"ok")
        client.close()
        with self.assertRaises(SinkCtrlNoComms):
            client.receive(timeout=0)

    def test_mtu_distinguishes_absent_sink_from_failed_read(self):
        self.assertIsNone(self.controller().mtu)
        sink = Mock(sink_id="sink0")
        client = self.controller(sinks=[sink])
        sink.read_config.side_effect = [({"max_mtu": 102}, False), OSError("offline"), ({}, True)]
        self.assertEqual(client.mtu, 102)
        for error in ("offline", "max_mtu"):
            with self.assertRaisesRegex(SinkCtrlNoComms, f"sink0.*{error}"):
                _ = client.mtu

    def test_stop_attempts_all_sinks_before_reporting_failures(self):
        sinks = [Mock(sink_id=name) for name in ("left", "middle", "right")]
        sinks[0].write_config.side_effect = OSError("disconnected")
        sinks[1].write_config.return_value = GatewayResultCode.GW_RES_INVALID_PARAM
        sinks[2].write_config.return_value = GatewayResultCode.GW_RES_OK
        client = self.controller(sinks=sinks, sink_ids=["left", "middle", "right", "absent"])
        with self.assertRaisesRegex(SinkCtrlNoComms, "left.*disconnected.*middle"):
            client.deinitialize_sink()
        for sink in sinks:
            sink.write_config.assert_called_once_with({"started": False})
