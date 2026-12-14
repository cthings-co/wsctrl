# Wirepas Sink Controller

Wirepas Sink Controller connects Python applications to the Wirepas
[Sink Service](https://github.com/wirepas/gateway/tree/master/sink_service)
via D-Bus. Controllers in one process share a receiver and have separate queues.

## Usage

```python
from wsctrl.sink_ctrl import SinkController

def request(payload):
    controller = SinkController(22, ep_src=77, ep_dst=66, sink_ids="sink0")
    try:
        controller.initialize_sink()
        controller.send(payload)
        return controller.receive()  # WirepasResponse
    finally:
        controller.close()
```

Supply a protocol-specific byte string as `payload`. In an async application,
use `await controller.async_receive()` and set a timeout with `asyncio.wait_for`.
See [WMB Controller](https://github.com/cthings-co/wmb-controller) for a full
application. Neighbor information (`Nbor`) still depends on
[gateway PR #296](https://github.com/wirepas/gateway/pull/296).

## Session behavior and compatibility

* `sink_ids` accepts a string or an iterable of sink names. Only selected sinks
  contribute replies. A unicast request accepts replies from the addressed node
  with the endpoints reversed. Group and broadcast destinations allow multiple
  sources. Use `pm=True` to accept other sources and endpoints. The sink selection
  and `ignored_ep_filter` (destination endpoints) still apply in this mode.
* `send()` and `initialize_sink()` raise `wsctrl.exceptions.SinkCtrlNoComms` if
  no selected sink is available, a bus operation fails or the gateway rejects it.
  A send stops at the first failure. Earlier sinks may already have sent it.
* `deinitialize_sink()` stops **physical radios**. It tries every available
  selected sink and reports all failures together. Missing sinks are skipped.
  Use `close()` to end a session while other users continue using the radios.
  Closing discards queued replies and wakes waiting readers with `SinkCtrlNoComms`.
  The last controller releases the D-Bus connection.
* Discovery waits up to 10 seconds. If the receiver dies, pending reads fail
  with `SinkCtrlNoComms`. Create a new controller to reconnect.
* Each session queues up to 256 replies. On overflow the oldest reply is
  discarded. The first drop logs a warning and `controller.dropped` counts them.
* `SinkController` now uses the Wirepas sink manager directly. It keeps the
  supported `ignored_ep_filter` keyword, `bus`, `sink_manager`, `run()`,
  `stop_dbus_client()` and event hooks. Code relying on `BusClient` inheritance
  or direct access to its GLib loop or C extension thread must use `close()`
  or the controller hooks instead. D-Bus callbacks run on the shared GLib
  thread. Keep overrides short and thread-safe.

## NOTE

For Debian 12 and lower, before installing `wsctrl`, install: `pip install pygobject==3.50` due to `libgirepository-2.0-dev` being not available.
