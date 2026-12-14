# SPDX-License-Identifier: Apache-2.0
"""Exercise the actual Wirepas SinkManager against a temporary D-Bus service."""
import asyncio
import gc
import os
import subprocess
import threading
import unittest
from unittest.mock import patch
from weakref import ref

from gi.repository import GLib
from pydbus import connect
from pydbus.generic import signal

from wsctrl.exceptions import SinkCtrlNoComms
from wsctrl.sink_ctrl import SinkController


class EchoSink:
    """
    <node><interface name='com.wirepas.sink.data1'>
      <signal name='MessageReceived'>
        <arg type='t'/><arg type='u'/><arg type='u'/><arg type='y'/><arg type='y'/>
        <arg type='u'/><arg type='y'/><arg type='y'/><arg type='ay'/>
      </signal>
      <method name='SendMessage'>
        <arg type='u' direction='in'/><arg type='y' direction='in'/>
        <arg type='y' direction='in'/><arg type='u' direction='in'/>
        <arg type='y' direction='in'/><arg type='b' direction='in'/>
        <arg type='y' direction='in'/><arg type='ay' direction='in'/>
        <arg type='u' direction='out'/>
      </method>
      <property name='NetworkAddress' type='u' access='read'/>
      <property name='StackStatus' type='y' access='read'/>
      <method name='SetStackState'><arg type='b' direction='in'/></method>
    </interface></node>
    """
    MessageReceived = signal()
    NetworkAddress = 208
    StackStatus = 1

    def SetStackState(self, started):
        self.StackStatus = 0 if started else 1

    def SendMessage(self, dst, src_ep, dst_ep, delay, qos, unack, hops, payload):
        self.MessageReceived(0, dst, 1, dst_ep, src_ep, 0, qos, 1, payload)
        return 0


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        daemon = subprocess.Popen(
            ["dbus-daemon", "--session", "--nofork", "--print-address=1"],
            stdout=subprocess.PIPE, text=True)
        cls.addClassCleanup(daemon.stdout.close)
        cls.addClassCleanup(daemon.wait, timeout=5)
        cls.addClassCleanup(daemon.terminate)
        address = daemon.stdout.readline().strip()
        if not address:
            raise RuntimeError("Cannot start private D-Bus")
        cls.enterClassContext(patch.dict(os.environ, DBUS_SYSTEM_BUS_ADDRESS=address))
        bus = cls.enterClassContext(connect(address))
        cls.sink = EchoSink()
        cls.enterClassContext(bus.publish("com.wirepas.sink.sink0", ("/com/wirepas/sink", cls.sink)))
        loop = GLib.MainLoop()
        thread = threading.Thread(target=loop.run, daemon=True)
        thread.start()
        cls.addClassCleanup(thread.join, timeout=5)
        cls.addClassCleanup(loop.quit)

    def controller(self, addr=22):
        client = SinkController(addr, ep_src=70, ep_dst=84)
        self.addCleanup(client.close)
        return client

    async def test_concurrent_clients_on_private_bus(self):
        first, second = await asyncio.gather(
            asyncio.to_thread(SinkController, 21, ep_src=70, ep_dst=84),
            asyncio.to_thread(SinkController, 22, ep_src=70, ep_dst=84))
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        self.assertIs(first.sink_manager, second.sink_manager)
        first.initialize_sink()
        self.assertEqual(self.sink.StackStatus, 0)
        for client, payload in ((second, b"a"), (first, b"b"), (second, b"c"), (first, b"d")):
            client.send(payload)
        for client, expected in ((first, [b"b", b"d"]), (second, [b"a", b"c"])):
            frames = [await asyncio.wait_for(client.async_receive(), 2) for _ in expected]
            self.assertEqual([frame.payload for frame in frames], expected)
        first.close()
        with self.assertRaises(SinkCtrlNoComms):
            first.send(b"stale")
        second.send(b"still active")
        self.assertEqual((await asyncio.wait_for(second.async_receive(), 2)).payload, b"still active")
        second.deinitialize_sink()
        self.assertEqual(self.sink.StackStatus, 1)
        second.close()
        async with asyncio.timeout(2):
            while not second.bus.con.is_closed():
                await asyncio.sleep(.01)

    async def test_handler_exception_does_not_interrupt_other_sessions(self):
        class BrokenHandler(SinkController):
            def on_data_received(self, **kwargs):
                raise RuntimeError("handler failed")

        broken = BrokenHandler(22)
        self.addCleanup(broken.close)
        client = self.controller()
        with self.assertLogs("wsctrl.gateway", "ERROR") as errors:
            client.send(b"ok")
            reply = await asyncio.wait_for(client.async_receive(), 2)
        self.assertIn("handler failed", errors.output[0])
        self.assertEqual(reply.payload, b"ok")

    async def test_controller_lifecycle_hooks(self):
        started = threading.Event()
        stopped = threading.Event()

        class WithHooks(SinkController):
            on_start_client = started.set
            on_stop_client = stopped.set

        client = WithHooks(22)
        self.addCleanup(client.close)
        task = asyncio.create_task(asyncio.to_thread(client.run))
        try:
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
        finally:
            client.stop_dbus_client()
            await asyncio.wait_for(task, 2)
        self.assertTrue(stopped.is_set())

    async def test_failed_connection_is_retryable(self):
        with patch("wsctrl.gateway._connect", side_effect=OSError("offline")):
            with self.assertRaisesRegex(SinkCtrlNoComms, "offline"):
                self.controller()
        self.controller().send(b"ok")

    async def test_last_subscriber_releases_discovery_and_signal_handlers(self):
        for explicit in (True, False):
            client = SinkController(22)
            manager = ref(client.sink_manager)
            connection = client.bus.con
            if explicit:
                client.close()
            del client
            async with asyncio.timeout(2):
                while not connection.is_closed() or manager() is not None:
                    await asyncio.sleep(.01)
                    gc.collect()

    async def test_dead_receiver_wakes_readers_and_allows_reconnect(self):
        client = self.controller()
        pending = asyncio.create_task(client.async_receive())
        await asyncio.sleep(0)
        client.bus.con.close_sync(None)
        with self.assertRaises(SinkCtrlNoComms):
            await asyncio.wait_for(pending, 2)
        with self.assertRaises(SinkCtrlNoComms):
            client.send(b"stale")
        fresh = self.controller()
        fresh.send(b"new")
        self.assertEqual((await asyncio.wait_for(fresh.async_receive(), 2)).payload, b"new")

    async def test_stalled_discovery_has_bounded_wait_and_releases_late_connection(self):
        release = threading.Event()
        entered = threading.Event()
        late = []

        def stalled(cancel):
            entered.set()
            release.wait(timeout=5)
            late.append(connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"]))
            return late[0]

        try:
            with patch("wsctrl.gateway._connect", side_effect=stalled) as connect_mock, \
                    patch("wsctrl.gateway.Gateway._connect_timeout", .25):
                waiting = asyncio.create_task(asyncio.to_thread(SinkController, 21))
                self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                results = await asyncio.gather(waiting, asyncio.to_thread(SinkController, 22),
                                               return_exceptions=True)
                for error in results:
                    self.assertIsInstance(error, SinkCtrlNoComms)
                    self.assertIn("Timed out", str(error))
                connect_mock.assert_called_once()
                self.assertTrue(connect_mock.call_args.args[0].is_cancelled())
            self.controller().send(b"retry")
        finally:
            release.set()
        async with asyncio.timeout(2):
            while not late or not late[0].con.is_closed():
                await asyncio.sleep(.01)
