# SPDX-License-Identifier: Apache-2.0
import asyncio
import unittest
from unittest.mock import patch

from wsctrl.exceptions import SinkCtrlNoComms
from wsctrl.receive_queue import ReceiveQueue
from wsctrl.sink_ctrl import SinkController, _Gateway


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_reader_and_overflow(self):
        queue = await asyncio.to_thread(ReceiveQueue, 2)
        reader = asyncio.create_task(queue.async_get())
        await asyncio.sleep(0)
        reader.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await reader
        for item in range(3):
            await asyncio.to_thread(queue.put, item)
        self.assertEqual(await queue.async_get(), 1)
        self.assertEqual(await asyncio.to_thread(queue.get), 2)
        self.assertEqual(queue.dropped, 1)
        self.assertTrue(queue.empty())

    async def test_concurrent_clients_on_private_bus(self):
        import os
        from gi.repository import GLib
        from pydbus import SessionBus

        # dbus-run-session supplies a private bus. Register the signal source
        # on a separate connection so it has its own unique sender name.
        self.assertIn("DBUS_SESSION_BUS_ADDRESS", os.environ)
        with patch("wirepas_gateway.dbus.dbus_client.SystemBus", SessionBus):
            first = SinkController(21, ep_src=70, ep_dst=84)
            second = SinkController(22, ep_src=70, ep_dst=84)
        self.assertIs(first.sink_manager, second.sink_manager)
        with self.assertRaises(SinkCtrlNoComms):
            first.send(b"no route")

        from gi.repository import Gio
        bus = Gio.DBusConnection.new_for_address_sync(
            os.environ["DBUS_SESSION_BUS_ADDRESS"],
            Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION,
            None, None)
        # Supply the sender mapping here. This test exercises two consumers of
        # the same real D-Bus signal independently of sinkService availability.
        manager = first.sink_manager
        with patch.object(manager, "get_sink_name", return_value="sink0"):
            for node, value in ((22, 1), (21, 2), (23, 3), (22, 4), (21, 5)):
                bus.emit_signal(None, "/com/wirepas/sink", "com.wirepas.sink.data1", "MessageReceived",
                                GLib.Variant("(tuuyyuyyay)", (0, node, 1, 84, 70, 0, 0, 1, [value])))
            for client, expected in ((first, [2, 5]), (second, [1, 4])):
                frames = [await asyncio.wait_for(client.async_receive(), 2) for _ in expected]
                self.assertEqual([frame.payload[0] for frame in frames], expected)
                self.assertTrue(client._responses.empty())
            _Gateway._instance.on_data_received("sink1", 0, 21, 1, 84, 70, 0, 0, 1, b"x")
            self.assertTrue(first._responses.empty())
        bus.close_sync(None)
