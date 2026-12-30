import asyncio
import unittest
from unittest import mock

from nats.aio.msg import Msg
from nats.aio.subscription import Subscription
from nats.errors import BadSubscriptionError
from nats.js.client import JetStreamContext


class SubscriptionCleanupTest(unittest.IsolatedAsyncioTestCase):
    async def test_drained_push_subscription_rejects_unsubscribe(self):
        nc = mock.Mock(is_closed=False, is_draining=False, is_reconnecting=False)
        nc._send_unsubscribe = mock.AsyncMock()
        nc.flush = mock.AsyncMock()

        async def callback(msg):
            pass

        sub = Subscription(nc, id=1, cb=callback)
        sub._jsi = mock.Mock(_hbtask=None, _fctask=None)
        sub._start(None)
        push = JetStreamContext.PushSubscription(mock.Mock(), sub, "stream", "consumer")
        try:
            await push.drain()
            assert sub._closed
            with self.assertRaises(BadSubscriptionError):
                await push.unsubscribe()
        finally:
            sub._stop_processing()
            await asyncio.gather(sub._wait_for_msgs_task, return_exceptions=True)

    async def test_message_survives_a_reader_cancelled_on_arrival(self):
        nc = mock.Mock(is_closed=False)
        readers = {
            "iterator": lambda sub: sub.messages.__anext__(),
            "next_msg": lambda sub: sub.next_msg(timeout=None),
        }
        for name, read in readers.items():
            # The message passes through a few loop steps before the reader has it.
            for steps in range(4):
                with self.subTest(reader=name, steps=steps):
                    sub = Subscription(nc, id=1)
                    sub._start(None)
                    reader = asyncio.create_task(read(sub))
                    for _ in range(3):
                        await asyncio.sleep(0)
                    for data in (b"first", b"second"):
                        sub._pending_size += len(data)
                        sub._pending_queue.put_nowait(Msg(nc, data=data))
                    for _ in range(steps):
                        await asyncio.sleep(0)
                    reader.cancel()
                    received = [
                        m.data for m in await asyncio.gather(reader, return_exceptions=True) if isinstance(m, Msg)
                    ]
                    while sub.pending_msgs:
                        received.append((await sub.next_msg()).data)

                    self.assertEqual(received, [b"first", b"second"])
                    self.assertEqual(sub.pending_bytes, 0)
                    # Used by drain(), it hangs when a message was never marked as done.
                    await asyncio.wait_for(sub._pending_queue.join(), 1)

    async def test_message_of_a_cancelled_reader_goes_to_a_waiting_reader(self):
        nc = mock.Mock(is_closed=False)
        sub = Subscription(nc, id=1)
        sub._start(None)
        cancelled = asyncio.create_task(sub.messages.__anext__())
        waiting = asyncio.create_task(sub.messages.__anext__())
        for _ in range(3):
            await asyncio.sleep(0)
        sub._pending_queue.put_nowait(Msg(nc, data=b"only"))
        await asyncio.sleep(0)
        cancelled.cancel()

        self.assertEqual((await asyncio.wait_for(waiting, 1)).data, b"only")
        self.assertTrue(cancelled.cancelled())

    async def test_unsubscribe_stops_callback_that_suppresses_cancellation(self):
        nc = mock.Mock(is_closed=False, is_draining=False, is_reconnecting=False)
        nc._send_unsubscribe = mock.AsyncMock()
        entered = asyncio.Event()
        calls = []

        async def callback(msg):
            calls.append(msg)
            entered.set()
            if len(calls) > 1:
                return
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                # Older asyncio.wait_for implementations can consume cancellation
                # when the awaited future has just completed.
                pass

        sub = Subscription(nc, id=1, cb=callback)
        first = Msg(nc, data=b"first")
        remaining = Msg(nc, data=b"remaining")
        sub._pending_size = len(first.data) + len(remaining.data)
        sub._pending_queue.put_nowait(first)
        sub._pending_queue.put_nowait(remaining)
        sub._start(None)
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            await sub.unsubscribe()
            await asyncio.wait_for(sub._wait_for_msgs_task, timeout=1)
            assert sub._wait_for_msgs_task.done()
            assert calls == [first]
            assert sub.pending_msgs == 1
            nc._remove_sub.assert_called_once_with(1)
        finally:
            sub._stop_processing()
            await asyncio.gather(sub._wait_for_msgs_task, return_exceptions=True)
