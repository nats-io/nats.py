"""Keepalive PINGs must notice a server that stopped answering."""

import asyncio
import time

import pytest
from nats.client import ClientStatus, connect
from nats.server import run

PING_INTERVAL = 1.0
MAX_OUTSTANDING_PINGS = 2
# _queue_ping disconnects when another PING would pass the max, so a freeze
# is noticed one interval after that many PINGs have gone unanswered.
DETECT_WITHIN = PING_INTERVAL * (MAX_OUTSTANDING_PINGS + 1)
# Scheduler slack. The protocol bound is DETECT_WITHIN; this is not part of it.
SLACK = 1.0


class _FreezingProxy:
    """Stops forwarding both ways and leaves the sockets open."""

    def __init__(self, upstream_port: int) -> None:
        self._upstream_port = upstream_port
        self.frozen = asyncio.Event()
        self.connections: set[asyncio.Task[None]] = set()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while (data := await reader.read(65536)) and not self.frozen.is_set():
            writer.write(data)
            await writer.drain()
        await asyncio.Event().wait()

    async def handle(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.connections.add(task)
        if self.frozen.is_set():
            await asyncio.Event().wait()
        server_reader, server_writer = await asyncio.open_connection("127.0.0.1", self._upstream_port)
        await asyncio.gather(
            self._pipe(client_reader, server_writer),
            self._pipe(server_reader, client_writer),
        )


async def _frozen_proxy_disconnect(server_port: int, name: str, publish_every: float | None) -> None:
    proxy = _FreezingProxy(server_port)
    listener = await asyncio.start_server(proxy.handle, "127.0.0.1", 0)
    sockets = listener.sockets
    assert sockets is not None
    proxy_port = sockets[0].getsockname()[1]
    client = await connect(
        f"nats://127.0.0.1:{proxy_port}",
        ping_interval=PING_INTERVAL,
        max_outstanding_pings=MAX_OUTSTANDING_PINGS,
    )
    detected = asyncio.Event()
    client.add_disconnected_callback(detected.set)
    await client.flush()

    proxy.frozen.set()
    frozen_at = time.monotonic()

    async def publisher() -> None:
        while publish_every is not None:
            await client.publish("demo", b"x")
            await asyncio.sleep(publish_every)

    task = asyncio.create_task(publisher())
    try:
        try:
            await asyncio.wait_for(detected.wait(), DETECT_WITHIN + SLACK)
        except TimeoutError:
            pytest.fail(f"{name}: no disconnect after {DETECT_WITHIN + SLACK:.1f} s, status {client.status.name}")
        elapsed = time.monotonic() - frozen_at
        print(f"{name}: disconnect detected {elapsed:.1f} s after the freeze", flush=True)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await client.close()
        listener.close()
        for connection in proxy.connections:
            connection.cancel()
        await asyncio.gather(*proxy.connections, return_exceptions=True)


@pytest.mark.asyncio
async def test_frozen_proxy_disconnects_idle_and_publishing_clients():
    """A server that stops answering is detected whether or not the client publishes.

    Same two cases as nats-io/nats.py#1159: an idle client, and a client publishing
    every 0.5s, each behind a proxy that freezes both directions without closing.
    """
    async with await run(port=0) as server:
        await _frozen_proxy_disconnect(server.port, "idle client", publish_every=None)
        await _frozen_proxy_disconnect(server.port, "client publishing every 0.5 s", publish_every=0.5)


class _DelayProxy:
    """Forwards both ways and delays server-to-client bytes so a PONG arrives late."""

    def __init__(self, upstream_port: int, delay: float) -> None:
        self._upstream_port = upstream_port
        self._delay = delay
        self.connections: set[asyncio.Task[None]] = set()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, delay: float) -> None:
        while data := await reader.read(65536):
            if delay:
                await asyncio.sleep(delay)
            writer.write(data)
            await writer.drain()

    async def handle(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.connections.add(task)
        server_reader, server_writer = await asyncio.open_connection("127.0.0.1", self._upstream_port)
        await asyncio.gather(
            self._pipe(client_reader, server_writer, 0.0),
            self._pipe(server_reader, client_writer, self._delay),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("max_outstanding_pings", "flush_count"),
    [(2, 2), (1, 1)],
)
async def test_flush_crossing_keepalive_tick_stays_connected(max_outstanding_pings: int, flush_count: int):
    """A flush PING is not a missed keepalive.

    The server answers, but the PONG is delayed past the next keepalive tick.
    Flush PINGs must not count toward max_outstanding_pings, or the timer closes
    a connection whose PONGs are still in flight. Two concurrent flushes with the
    default limit of 2, and one flush with the limit set to 1, are the cases from
    the review of nats-io/nats.py#1161.
    """
    ping_interval = 0.5
    pong_delay = 0.25
    flush_at = 0.35

    async with await run(port=0) as server:
        proxy = _DelayProxy(server.port, pong_delay)
        listener = await asyncio.start_server(proxy.handle, "127.0.0.1", 0)
        sockets = listener.sockets
        assert sockets is not None
        proxy_port = sockets[0].getsockname()[1]
        client = await connect(
            f"nats://127.0.0.1:{proxy_port}",
            ping_interval=ping_interval,
            max_outstanding_pings=max_outstanding_pings,
        )
        disconnected = asyncio.Event()
        client.add_disconnected_callback(disconnected.set)
        try:
            await asyncio.sleep(flush_at)
            await asyncio.wait_for(
                asyncio.gather(*[client.flush(timeout=2.0) for _ in range(flush_count)]),
                timeout=2.0,
            )
            assert not disconnected.is_set()
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
            listener.close()
            for connection in proxy.connections:
                connection.cancel()
            await asyncio.gather(*proxy.connections, return_exceptions=True)
