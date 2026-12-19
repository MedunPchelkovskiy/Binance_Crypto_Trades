# tests/test_binance_client.py
"""Tests for stream_agg_trades without a network.

The SDK client is replaced by a fake, and the module's `time` and `asyncio`
names by fakes with a manual clock, so the 1 s loop and the 30 s silence
timeout run instantly. Only the names inside binance_client are patched,
the real event loop keeps using the real clock.

Each test stops the endless loop by raising CancelledError from on_sleep.
Prometheus metrics are global, so the tests compare before/after values.
"""
import asyncio
from types import SimpleNamespace

from clients import binance_client
from monitoring import prometheus_metrics as m


def val(metric):
    return metric._value.get()


class Env:
    """Manual clock: every fake sleep moves time forward and calls on_sleep."""

    def __init__(self):
        self.now = 1000.0
        self.tick = 0
        self.on_sleep = lambda seconds: None

    async def sleep(self, seconds):
        self.now += seconds
        self.tick += 1
        self.on_sleep(seconds)


class FakeStream:
    def __init__(self):
        self.handlers = {}

    def on(self, event, handler):
        self.handlers[event] = handler


class FakeConnection:
    def __init__(self):
        self.streams = {}
        self.closed = 0

    async def agg_trade(self, symbol):
        stream = FakeStream()
        self.streams[symbol] = stream
        return stream

    async def close_connection(self, close_session=False):
        self.closed += 1

    def deliver(self, symbol="btcusdt", data="x"):
        self.streams[symbol].handlers["message"](data)


class FakeClient:
    """Returns the given items one per connection attempt; an Exception is raised."""

    def __init__(self, *items):
        self.items = list(items)
        self.attempts = 0
        self.websocket_streams = self

    async def create_connection(self):
        self.attempts += 1
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def stop():
    raise asyncio.CancelledError()


def run_stream(monkeypatch, env, fake, on_message=None):
    monkeypatch.setattr(binance_client, "client", fake)
    monkeypatch.setattr(
        binance_client, "time",
        SimpleNamespace(monotonic=lambda: env.now, time=lambda: env.now),
    )
    monkeypatch.setattr(
        binance_client, "asyncio",
        SimpleNamespace(sleep=env.sleep, CancelledError=asyncio.CancelledError),
    )
    try:
        asyncio.run(binance_client.stream_agg_trades(
            ["btcusdt"], on_message or (lambda data: None)))
    except asyncio.CancelledError:
        pass


def test_first_connection_is_not_counted_as_reconnect(monkeypatch):
    env, conn = Env(), FakeConnection()
    fake = FakeClient(conn)
    env.on_sleep = lambda seconds: stop() if env.tick >= 2 else None
    reconnects, attempts = val(m.binance_reconnects_total), val(m.binance_connection_attempts_total)

    run_stream(monkeypatch, env, fake)

    assert val(m.binance_reconnects_total) == reconnects
    assert val(m.binance_connection_attempts_total) == attempts + 1


def test_reconnect_after_silence_is_counted_and_health_and_rate_are_reset(monkeypatch):
    env, conn1, conn2 = Env(), FakeConnection(), FakeConnection()
    fake = FakeClient(conn1, conn2)
    seen = {}

    def on_sleep(seconds):
        if env.tick == 1:
            conn1.deliver()
        if env.tick == 2:
            seen["healthy_with_data"] = val(m.binance_stream_healthy)
        if seconds == binance_client.RECONNECT_DELAY_SEC:
            seen["healthy_down"] = val(m.binance_stream_healthy)
            seen["rate_down"] = val(m.binance_message_rate)
        if fake.attempts >= 2:
            stop()

    env.on_sleep = on_sleep
    reconnects, attempts = val(m.binance_reconnects_total), val(m.binance_connection_attempts_total)

    run_stream(monkeypatch, env, fake)

    assert seen == {"healthy_with_data": 1, "healthy_down": 0, "rate_down": 0}
    assert conn1.closed == 1
    assert val(m.binance_reconnects_total) == reconnects + 1
    assert val(m.binance_connection_attempts_total) == attempts + 2


def test_connected_but_silent_stream_is_not_healthy(monkeypatch):
    env, conn = Env(), FakeConnection()
    fake = FakeClient(conn)
    seen = {}

    def on_sleep(seconds):
        if env.tick == 5:
            seen["healthy"] = val(m.binance_stream_healthy)
            stop()

    env.on_sleep = on_sleep
    m.binance_stream_healthy.set(1)  # a stale value from before must not survive

    run_stream(monkeypatch, env, fake)

    # no message yet on this connection -> not healthy, although connected
    assert seen["healthy"] == 0


def test_connection_error_resets_health_and_is_counted(monkeypatch):
    env, conn = Env(), FakeConnection()
    fake = FakeClient(RuntimeError("boom"), conn)
    seen = {}

    def on_sleep(seconds):
        if seconds == binance_client.RECONNECT_DELAY_SEC:
            seen["healthy"] = val(m.binance_stream_healthy)
        if fake.attempts >= 2:
            stop()

    env.on_sleep = on_sleep
    m.binance_stream_healthy.set(1)
    errors, reconnects = val(m.binance_connection_errors), val(m.binance_reconnects_total)
    attempts = val(m.binance_connection_attempts_total)

    run_stream(monkeypatch, env, fake)

    assert seen["healthy"] == 0
    assert val(m.binance_connection_errors) == errors + 1
    assert val(m.binance_connection_attempts_total) == attempts + 2
    # nothing had connected before, so the later success is still a first connection
    assert val(m.binance_reconnects_total) == reconnects


def test_callback_exception_is_contained_and_counted(monkeypatch):
    env, conn = Env(), FakeConnection()
    fake = FakeClient(conn)
    seen = {}

    def on_message(data):
        raise ValueError("bad message")

    def on_sleep(seconds):
        if env.tick == 1:
            try:
                conn.deliver()
            except Exception as e:  # must not happen
                seen["raised"] = e
        if env.tick >= 2:
            stop()

    env.on_sleep = on_sleep
    callback_errors, received = val(m.binance_callback_errors_total), val(m.binance_messages_received_total)
    connection_errors = val(m.binance_connection_errors)

    run_stream(monkeypatch, env, fake, on_message=on_message)

    assert "raised" not in seen
    assert val(m.binance_callback_errors_total) == callback_errors + 1
    assert val(m.binance_messages_received_total) == received + 1
    assert val(m.binance_connection_errors) == connection_errors  # the stream was not touched


def test_last_message_timestamp_is_updated(monkeypatch):
    env, conn = Env(), FakeConnection()
    fake = FakeClient(conn)

    def on_sleep(seconds):
        if env.tick == 1:
            conn.deliver()
        if env.tick >= 2:
            stop()

    env.on_sleep = on_sleep

    run_stream(monkeypatch, env, fake)

    assert val(m.binance_last_message_timestamp_seconds) == env.now - 1  # delivered during tick 1
