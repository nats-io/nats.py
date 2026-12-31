import asyncio
import datetime
from typing import Optional
from unittest import mock

import pytest

import nats.js.api as api
import nats.js.errors
from nats.js.kv import KeyValue


def _make_consumer_info(num_pending: int, delivered_consumer_seq: Optional[int]):
    delivered = (
        api.SequenceInfo(consumer_seq=delivered_consumer_seq, stream_seq=delivered_consumer_seq)
        if delivered_consumer_seq is not None
        else None
    )
    return api.ConsumerInfo(
        name="ephemeral",
        stream_name="KV_TEST",
        config=api.ConsumerConfig(filter_subject=">"),
        created=datetime.datetime.now(datetime.timezone.utc),
        delivered=delivered,
        num_pending=num_pending,
    )


def _make_kv_msg(key: str, stream_seq: int, num_pending: int):
    msg = mock.MagicMock()
    msg.subject = f"$KV.TEST.{key}"
    msg.data = b""
    msg.header = None
    msg.metadata = mock.MagicMock()
    msg.metadata.sequence.stream = stream_seq
    msg.metadata.num_pending = num_pending
    msg.metadata.timestamp = datetime.datetime.now(datetime.timezone.utc)
    return msg


@pytest.mark.asyncio
async def test_kv_keys_in_flight_entries_not_preempted_by_none():
    """
    Regression test for #1129:
    When the server has already pushed existing keys (cinfo.num_pending == 0,
    cinfo.delivered.consumer_seq > 0) but the client has not processed them yet
    (sub.delivered == 0), watch() must not enqueue a premature None sentinel
    before the in-flight entries arrive.
    """
    captured_cb = None
    watch_consumer_info_called = asyncio.Event()
    sub = mock.MagicMock()
    sub.delivered = 0

    async def fake_consumer_info():
        watch_consumer_info_called.set()
        return _make_consumer_info(num_pending=0, delivered_consumer_seq=2)

    sub.consumer_info = mock.AsyncMock(side_effect=fake_consumer_info)
    sub.unsubscribe = mock.AsyncMock()

    async def fake_subscribe(*args, **kwargs):
        nonlocal captured_cb
        captured_cb = kwargs["cb"]
        return sub

    js = mock.MagicMock()
    js._timeout = 5
    js.subscribe = mock.AsyncMock(side_effect=fake_subscribe)

    kv = KeyValue(name="TEST", stream="KV_TEST", pre="$KV.TEST.", js=js, direct=False)

    async def deliver_in_flight():
        await watch_consumer_info_called.wait()
        # Yield one loop turn so watch() completes its post-consumer_info check
        # while sub.delivered is still 0.
        await asyncio.sleep(0)
        assert captured_cb is not None
        await captured_cb(_make_kv_msg("node-1", stream_seq=1, num_pending=1))
        await captured_cb(_make_kv_msg("node-2", stream_seq=2, num_pending=0))

    delivery_task = asyncio.create_task(deliver_in_flight())
    try:
        keys = await asyncio.wait_for(kv.keys(), timeout=2.0)
    finally:
        await delivery_task

    assert keys == ["node-1", "node-2"]
    sub.unsubscribe.assert_awaited_once()


@pytest.mark.asyncio
async def test_watch_cancelled_during_consumer_info_unsubscribes():
    started = asyncio.Event()

    async def blocked_info():
        started.set()
        await asyncio.Future()

    sub = mock.MagicMock()
    sub.consumer_info = mock.AsyncMock(side_effect=blocked_info)
    sub.unsubscribe = mock.AsyncMock(side_effect=nats.errors.ConnectionClosedError)
    js = mock.MagicMock()
    js.subscribe = mock.AsyncMock(return_value=sub)
    kv = KeyValue(name="TEST", stream="KV_TEST", pre="$KV.TEST.", js=js, direct=False)

    task = asyncio.create_task(kv.watchall())
    await asyncio.wait_for(started.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    sub.unsubscribe.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("delivered_seq", [0, None])
async def test_kv_keys_truly_empty_bucket_raises_no_keys_error(delivered_seq):
    sub = mock.MagicMock()
    sub.delivered = 0
    sub.consumer_info = mock.AsyncMock(
        return_value=_make_consumer_info(num_pending=0, delivered_consumer_seq=delivered_seq)
    )
    sub.unsubscribe = mock.AsyncMock()

    js = mock.MagicMock()
    js._timeout = 5
    js.subscribe = mock.AsyncMock(return_value=sub)

    kv = KeyValue(name="TEST", stream="KV_TEST", pre="$KV.TEST.", js=js, direct=False)

    with pytest.raises(nats.js.errors.NoKeysError):
        await asyncio.wait_for(kv.keys(), timeout=2.0)
    sub.unsubscribe.assert_awaited_once()
