# SPDX-License-Identifier: Apache-2.0
"""Exercise the actual Wirepas SinkManager against a temporary D-Bus service."""
import asyncio
import gc
import os
import subprocess
import sys
import threading
import unittest
from contextlib import contextmanager
from unittest.mock import patch
from weakref import ref

from gi.repository import Gio, GLib
from pydbus import connect
from pydbus.generic import signal
from wirepas_gateway.dbus.sink_manager import SinkManager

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

        broken = BrokenHandler(22, ep_src=70, ep_dst=84)
        self.addCleanup(broken.close)
        client = self.controller()
        with self.assertLogs("wsctrl.gateway", "ERROR") as errors:
            client.send(b"ok")
            reply = await asyncio.wait_for(client.async_receive(), 2)
        self.assertIn("handler failed", errors.output[0])
        self.assertEqual(reply.payload, b"ok")

    async def test_custom_hooks_only_receive_matching_frames(self):
        legacy_frames = []
        responses = []

        class Legacy(SinkController):
            def on_data_received(self, **fields):
                legacy_frames.append(fields["data"])

        class Observer(SinkController):
            def handle_response(self, response):
                responses.append(response)
                super().handle_response(response)

        legacy = Legacy(22, ep_src=70, ep_dst=84)
        self.addCleanup(legacy.close)
        ignored = Legacy(22, pm=True, ignored_ep_filter=[70, 71])
        self.addCleanup(ignored.close)
        other = Legacy(22, pm=True, sink_ids="other")
        self.addCleanup(other.close)
        # A callback installed on an individual controller also gets filtered.
        custom = self.controller(24)
        custom.on_data_received = lambda **fields: legacy_frames.append(fields["data"])
        observer = Observer(22, ep_src=70, ep_dst=84)
        self.addCleanup(observer.close)

        # The matching echo is a barrier for the earlier signals on this bus.
        custom.send(b"custom")
        self.controller(23).send(b"wrong node")
        different = SinkController(22, ep_src=71, ep_dst=84)
        self.addCleanup(different.close)
        different.send(b"wrong endpoint")
        observer.send(b"match")
        reply = await asyncio.wait_for(observer.async_receive(), 2)
        self.assertEqual(reply.payload, b"match")
        self.assertEqual(legacy_frames, [b"custom", b"match"])
        self.assertEqual(responses, [reply])

    async def test_forwarded_callback_keeps_the_subscribers_filter(self):
        source = self.controller(21)
        target = self.controller(22)
        source.on_data_received = target.on_data_received
        target.send(b"once")
        target.send(b"next")
        replies = [await asyncio.wait_for(target.async_receive(), 2) for _ in range(2)]
        self.assertEqual([reply.payload for reply in replies], [b"once", b"next"])

    async def test_closed_session_does_not_invoke_response_hook(self):
        responses = []
        client = self.controller()
        client.handle_response = responses.append
        client.close()
        client.on_data_received("sink0", 0, 22, 1, 84, 70, 0, 0, 1, b"late")
        self.assertEqual(responses, [])

    async def test_hotplug_publishes_sinks_before_hooks_on_receiver_thread(self):
        added, removed = threading.Event(), threading.Event()
        readers = set()
        get_sinks = SinkManager.get_sinks

        def record_reader(manager):
            readers.add(threading.current_thread())
            return get_sinks(manager)

        class Hotplug(SinkController):
            def on_sink_connected(self, name):
                if name == "extra":
                    self.send(b"from hook")
                    added.set()

            def on_sink_disconnected(self, name):
                if name == "extra":
                    removed.set()

        with patch.object(SinkManager, "get_sinks", record_reader):
            client = Hotplug(22, sink_ids="extra")
            self.addCleanup(client.close)
            other = self.controller()
            with connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"]) as extra:
                # Keep the object exported while releasing and reacquiring its name.
                with extra.register_object("/com/wirepas/sink", EchoSink(), None):
                    for _ in range(3):
                        added.clear()
                        removed.clear()
                        with extra.request_name("com.wirepas.sink.extra"):
                            await asyncio.to_thread(other.send, b"other")
                            self.assertTrue(await asyncio.to_thread(added.wait, 2))
                            self.assertEqual((await asyncio.wait_for(client.async_receive(), 2)).payload,
                                             b"from hook")
                            self.assertEqual((await asyncio.wait_for(other.async_receive(), 2)).payload,
                                             b"other")
                        self.assertTrue(await asyncio.to_thread(removed.wait, 2))
                        with self.assertRaisesRegex(SinkCtrlNoComms, "No selected sink"):
                            client.send(b"gone")
            self.assertEqual(len(readers), 1)
            self.assertEqual(readers.pop().name, "wsctrl-dbus")

    async def test_interpreter_exit_with_open_controller(self):
        # A global reference keeps the controller alive until module teardown.
        result = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c",
             "from wsctrl.sink_ctrl import SinkController; client = SinkController(22)"],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("Exception ignored", result.stderr)
        self.assertNotIn("sys.meta_path is None", result.stderr)

    async def test_gc_during_dispatch_does_not_change_the_registry_snapshot(self):
        live = self.controller()
        held = [SinkController(23)]
        held[0].cycle = held[0]
        gone = ref(held[0])

        def snapshot(values):
            # Force cyclic GC between two items instead of relying on its timing.
            iterator = iter(values)
            first = next(iterator)
            held.clear()
            gc.collect()
            return (first, *iterator)

        with patch("wsctrl.gateway.tuple", snapshot, create=True):
            live.send(b"after gc")
            result = await asyncio.wait_for(live.async_receive(), 2)
        self.assertIsNone(gone())
        self.assertEqual(result.payload, b"after gc")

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

    async def test_discovery_finishes_while_async_close_is_pending(self):
        closing = threading.Event()
        worker = None

        def discovery(bus):
            nonlocal worker
            worker = threading.current_thread()
            closing.wait(2)

        # Delay completion of GIO's async close until after the receiver
        # exits. Discovery can finish independently during that interval.
        bus = connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"])
        self.addCleanup(lambda: bus.con.is_closed() or bus.con.close_sync(None))
        with (
            patch("wsctrl.gateway._connect", return_value=bus),
            patch("wsctrl.gateway.Gateway._listen", side_effect=discovery),
            patch("wsctrl.gateway.Gateway._connect_timeout", .25),
            patch.object(bus.con, "close", side_effect=lambda _: closing.set()) as close,
        ):
            with self.assertRaisesRegex(SinkCtrlNoComms, "Timed out"):
                await asyncio.to_thread(SinkController, 21)
            close.assert_called_once_with(None)
            self.assertIsNotNone(worker)
            await asyncio.to_thread(worker.join, 2)
            self.assertFalse(worker.is_alive())
            self.assertFalse(bus.con.is_closed(), "receiver closed the connection a second time")

    async def test_failed_sync_close_falls_back_to_async_close(self):
        client = self.controller()
        con = client.bus.con
        self.addCleanup(lambda: con.is_closed() or con.close_sync(None))
        with (
            patch.object(con, "close_sync", side_effect=OSError("cannot close synchronously")) as sync,
            patch.object(con, "close", wraps=con.close) as fallback,
            self.assertLogs("wsctrl.gateway", "WARNING") as logs,
        ):
            client.close()
            async with asyncio.timeout(2):
                while not con.is_closed():
                    await asyncio.sleep(.01)
            sync.assert_called_once_with(None)
            fallback.assert_called_once_with(None)
            self.assertIn("cannot close synchronously", logs.output[0])

    async def test_failed_async_close_interrupts_stalled_introspection(self):
        bus = connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"])
        self.addCleanup(lambda: bus.con.is_closed() or bus.con.close_sync(None))
        with (
            patch("wsctrl.gateway._connect", return_value=bus),
            patch.object(bus.con, "close", side_effect=OSError("cannot start close")) as close,
            patch.object(bus.con, "close_sync", wraps=bus.con.close_sync) as close_sync,
            self.assertLogs("wsctrl.gateway", "WARNING") as logs,
        ):
            await self._timeout_during_introspection()
            self.assertIn("cannot start close", logs.output[0])
            close.assert_called_once_with(None)
            close_sync.assert_called_once_with(None)
            self.assertTrue(bus.con.is_closed())
        self.controller().send(b"retry")

    async def test_timeout_interrupts_introspection_after_connect(self):
        await self._timeout_during_introspection()
        self.controller().send(b"retry")

    @contextmanager
    def stalled_sink(self):
        # A named service that accepts the D-Bus request but never answers.
        attempted = threading.Event()

        def ignore_introspection(connection, message, incoming, data):
            if (incoming and message.get_message_type() == Gio.DBusMessageType.METHOD_CALL
                    and message.get_member() == "Introspect"):
                attempted.set()
                return None
            return message

        with connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"]) as stalled:
            stalled.con.add_filter(ignore_introspection, None)
            with stalled.request_name("com.wirepas.sink.stalled"):
                yield attempted

    async def _timeout_during_introspection(self):
        with self.stalled_sink() as attempted:
            previous = set(threading.enumerate())
            with patch("wsctrl.gateway.Gateway._connect_timeout", .5):
                with self.assertRaisesRegex(SinkCtrlNoComms, "Timed out"):
                    await asyncio.to_thread(SinkController, 21)
            self.assertTrue(attempted.is_set())
            for thread in set(threading.enumerate()) - previous:
                if thread.name in ("wsctrl-dbus", "wsctrl-close"):
                    await asyncio.to_thread(thread.join, 2)
                    self.assertFalse(thread.is_alive(), "discovery was left running")

    async def test_last_close_interrupts_stalled_hotplug(self):
        client = self.controller()
        con = client.bus.con
        self.addCleanup(lambda: con.is_closed() or con.close_sync(None))
        with self.stalled_sink() as attempted:
            self.assertTrue(await asyncio.to_thread(attempted.wait, 2))
            client.close()
            async with asyncio.timeout(2):
                while not con.is_closed():
                    await asyncio.sleep(.01)

    async def test_stalled_hotplug_does_not_strand_an_existing_session(self):
        client = self.controller()
        connected = threading.Event()
        client.on_sink_connected = lambda name: connected.set() if name == "stalled" else None
        with (
            patch("wsctrl.gateway.Gateway._connect_timeout", .25),
            self.assertLogs("wsctrl.gateway", "WARNING") as logs,
            self.stalled_sink() as attempted,
        ):
            self.assertTrue(await asyncio.to_thread(attempted.wait, 2))
            client.send(b"still online")
            reply = await asyncio.wait_for(client.async_receive(), 2)
            self.assertEqual(reply.payload, b"still online")
            self.assertIn("stalled", logs.output[0])

        # A healthy replacement with the same name must be discoverable.
        with connect(os.environ["DBUS_SYSTEM_BUS_ADDRESS"]) as replacement:
            with replacement.publish("com.wirepas.sink.stalled", ("/com/wirepas/sink", EchoSink())):
                self.assertTrue(await asyncio.to_thread(connected.wait, 2))
                restored = SinkController(22, sink_ids="stalled")
                self.addCleanup(restored.close)
                restored.send(b"returned")
                reply = await asyncio.wait_for(restored.async_receive(), 2)
                self.assertEqual(reply.payload, b"returned")
