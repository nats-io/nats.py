import asyncio
import base64
import datetime
import inspect
import io
import json
import os
import random
import re
import string
import tempfile
import time
import unittest
import uuid
from hashlib import sha256
from unittest import mock

import nats.js.api
import nats.js.kv
import pytest
from nats.aio.client import Client as NATS
from nats.aio.errors import *
from nats.aio.msg import Msg
from nats.errors import *
from nats.js.client import JetStreamContext
from nats.js.errors import *

import nats
from tests.utils import *

try:
    from fast_mail_parser import parse_email
except ImportError:
    parse_email = None


class APIDataClassTest(unittest.TestCase):
    def test_expected_last_subject_sequence_subject(self):
        header = nats.js.api.Header.EXPECTED_LAST_SUBJECT_SEQUENCE_SUBJECT
        assert header.value == "Nats-Expected-Last-Subject-Sequence-Subject"

    def test_api_stats_level_present(self):
        """APIStats parses level field from server response."""
        resp = {"total": 5, "errors": 1, "level": 1}
        stats = nats.js.api.APIStats.from_response(resp)
        assert stats.level == 1

    def test_api_stats_level_absent(self):
        """APIStats.level is None when server does not send it (pre-2.11)."""
        resp = {"total": 5, "errors": 1}
        stats = nats.js.api.APIStats.from_response(resp)
        assert stats.level is None

    def test_stream_config_subject_delete_marker_ttl_as_dict(self):
        """subject_delete_marker_ttl is serialized to nanoseconds."""
        config = nats.js.api.StreamConfig(
            name="test",
            subjects=["test.*"],
            subject_delete_marker_ttl=30.0,
        )
        d = config.as_dict()
        assert d["subject_delete_marker_ttl"] == 30 * 10**9

    def test_stream_config_subject_delete_marker_ttl_omitted_when_none_or_zero(self):
        """subject_delete_marker_ttl is not sent when None or zero (server ignores 0; omission is correct)."""
        config = nats.js.api.StreamConfig(name="test", subjects=["test.*"])
        d = config.as_dict()
        assert "subject_delete_marker_ttl" not in d

        config_zero = nats.js.api.StreamConfig(name="test", subjects=["test.*"], subject_delete_marker_ttl=0.0)
        d_zero = config_zero.as_dict()
        assert "subject_delete_marker_ttl" not in d_zero

    def test_stream_config_subject_delete_marker_ttl_from_response(self):
        """subject_delete_marker_ttl is deserialized from nanoseconds to seconds."""
        resp = {
            "name": "test",
            "subjects": ["test.*"],
            "storage": "file",
            "num_replicas": 1,
            "subject_delete_marker_ttl": 30 * 10**9,
        }
        config = nats.js.api.StreamConfig.from_response(resp)
        assert config.subject_delete_marker_ttl == 30.0

    def test_stream_config_subject_delete_marker_ttl_fractional(self):
        """sub-second values are truncated to integer nanoseconds."""
        config = nats.js.api.StreamConfig(
            name="test",
            subjects=["test.*"],
            subject_delete_marker_ttl=0.5,
        )
        d = config.as_dict()
        assert d["subject_delete_marker_ttl"] == 500_000_000

    def test_key_value_config_limit_marker_ttl(self):
        """KeyValueConfig accepts limit_marker_ttl field."""
        cfg = nats.js.api.KeyValueConfig(bucket="TEST", limit_marker_ttl=60.0)
        assert cfg.limit_marker_ttl == 60.0

    def test_key_value_config_limit_marker_ttl_not_in_as_dict(self):
        """limit_marker_ttl is client-side only and must not appear in as_dict output."""
        cfg = nats.js.api.KeyValueConfig(bucket="TEST", limit_marker_ttl=60.0)
        d = cfg.as_dict()
        assert "limit_marker_ttl" not in d

    def test_bucket_config_ttl_round_trip(self):
        for config_class in (nats.js.api.KeyValueConfig, nats.js.api.ObjectStoreConfig):
            with self.subTest(config_class=config_class):
                config = config_class(bucket="TEST", ttl=1.5)
                data = config.as_dict()
                assert data["ttl"] == 1500000000
                restored = config_class.from_response(data)
                assert restored.ttl == 1.5

    def test_key_value_config_metadata(self):
        for metadata in (None, {}, {"owner": "example", "environment": "test"}):
            with self.subTest(metadata=metadata):
                config = nats.js.api.KeyValueConfig(bucket="TEST", metadata=metadata)
                data = config.as_dict()
                if metadata is None:
                    assert "metadata" not in data
                else:
                    assert data["metadata"] == metadata
                restored = nats.js.api.KeyValueConfig.from_response(data)
                assert restored.metadata == metadata

    def test_key_value_config_metadata_override(self):
        config = nats.js.api.KeyValueConfig(bucket="TEST", metadata={"owner": "original"})
        updated = config.evolve(metadata={"owner": "updated"})
        assert updated.metadata == {"owner": "updated"}
        assert config.metadata == {"owner": "original"}

    def test_parse_utc_iso_accepts_rfc3339_variants(self):
        utc = datetime.timezone.utc
        cases = {
            "2026-08-28T05:27:00Z": datetime.datetime(2026, 8, 28, 5, 27, tzinfo=utc),
            "2026-08-28T05:27:00.123": datetime.datetime(2026, 8, 28, 5, 27, 0, 123000, tzinfo=utc),
            "2026-08-28T05:27:00.123-05:00": datetime.datetime(2026, 8, 28, 10, 27, 0, 123000, tzinfo=utc),
            "2026-08-28T05:27:00.123456789+00:00": datetime.datetime(2026, 8, 28, 5, 27, 0, 123456, tzinfo=utc),
            "2026-08-28T05:27:00.123456789Z": datetime.datetime(2026, 8, 28, 5, 27, 0, 123456, tzinfo=utc),
            "2026-08-28T05:27:00+02:00": datetime.datetime(2026, 8, 28, 3, 27, tzinfo=utc),
        }
        for time_string, expected in cases.items():
            with self.subTest(time_string=time_string):
                parsed = nats.js.api.Base._parse_utc_iso(time_string)
                assert parsed == expected
                assert parsed.tzinfo is utc
                # Formatting the parsed value must parse back to the same instant.
                assert nats.js.api.Base._parse_utc_iso(nats.js.api.Base._to_utc_iso(parsed)) == expected

    def test_consumer_config_opt_start_time_with_negative_offset(self):
        config = nats.js.api.ConsumerConfig.from_response({"opt_start_time": "2026-08-28T05:27:00.123-05:00"})
        assert config.opt_start_time == datetime.datetime(2026, 8, 28, 10, 27, 0, 123000, tzinfo=datetime.timezone.utc)

    def test_cluster_info_leader_since_without_fraction(self):
        info = nats.js.api.ClusterInfo.from_response({"leader": "peer-a", "leader_since": "2026-08-28T05:27:00Z"})
        assert info.leader_since == datetime.datetime(2026, 8, 28, 5, 27, tzinfo=datetime.timezone.utc)


class CallbackTest(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()

    def tearDown(self):
        self.loop.close()

    @async_test
    async def test_sequence_mismatch_error_callback_exception_is_protected(self):
        nc = NATS()
        callback_errors = []

        async def bad_error_cb(error):
            callback_errors.append(error)
            raise RuntimeError("bad error callback")

        class MismatchMessage:
            headers = {nats.js.api.Header.LAST_CONSUMER: "1"}

        nc._error_cb = bad_error_cb
        jsi = JetStreamContext._JSI(
            js=nc.jetstream(),
            conn=nc,
            stream="stream",
            ordered=False,
            psub=None,
            sub=None,
            ccreq=None,
        )
        jsi._cmeta = "$JS.ACK.stream.consumer.1.2.3.1700000000000000000.0"

        with self.assertLogs("nats.aio.client", level="ERROR"):
            await jsi.check_for_sequence_mismatch(MismatchMessage())

        self.assertEqual(len(callback_errors), 1)
        self.assertIsInstance(callback_errors[0], ConsumerSequenceMismatchError)

    @async_test
    async def test_recreate_consumer_error_callback_exception_is_protected(self):
        nc = NATS()
        callback_errors = []

        async def bad_error_cb(error):
            callback_errors.append(error)
            raise RuntimeError("bad error callback")

        class FailingJetStreamManager:
            async def add_consumer(self, stream, config, timeout):
                raise RuntimeError("consumer recreation failed")

        class FailingJetStream:
            _jsm = FailingJetStreamManager()
            _timeout = 1

        class PushSubscription:
            _consumer = None

        nc._error_cb = bad_error_cb
        jsi = JetStreamContext._JSI(
            js=FailingJetStream(),
            conn=nc,
            stream="stream",
            ordered=True,
            psub=PushSubscription(),
            sub=None,
            ccreq=None,
        )

        with self.assertLogs("nats.aio.client", level="ERROR"):
            await jsi.recreate_consumer()

        self.assertEqual(len(callback_errors), 1)
        self.assertEqual(str(callback_errors[0]), "consumer recreation failed")


class PublishTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_publish(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()

        with pytest.raises(NoStreamResponseError):
            await js.publish("foo", b"bar")

        await js.add_stream(name="QUUX", subjects=["quux"])

        ack = await js.publish("quux", b"bar:1", stream="QUUX")
        assert ack.stream == "QUUX"
        assert ack.seq == 1

        ack = await js.publish("quux", b"bar:2")
        assert ack.stream == "QUUX"
        assert ack.seq == 2

        with pytest.raises(BadRequestError) as err:
            await js.publish("quux", b"bar", stream="BAR")
        assert err.value.err_code == 10060

        await nc.close()

    @async_test
    async def test_publish_verbose(self):
        nc = NATS()
        await nc.connect(verbose=False)
        js = nc.jetstream()

        with pytest.raises(NoStreamResponseError):
            await js.publish("foo", b"bar")

        await js.add_stream(name="QUUX", subjects=["quux"])

        ack = await js.publish("quux", b"bar:1", stream="QUUX")
        assert ack.stream == "QUUX"
        assert ack.seq == 1

        ack = await js.publish("quux", b"bar:2")
        assert ack.stream == "QUUX"
        assert ack.seq == 2

        with pytest.raises(BadRequestError) as err:
            await js.publish("quux", b"bar", stream="BAR")
        assert err.value.err_code == 10060

        await nc.close()

    @async_test
    async def test_publish_async(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream(publish_async_max_pending=10)

        # Ensure that awaiting pending when there are none is fine.
        await js.publish_async_completed()
        self.assertEqual(js.publish_async_pending(), 0)

        future = await js.publish_async("foo", b"bar")
        self.assertEqual(js.publish_async_pending(), 1)
        with pytest.raises(NoStreamResponseError):
            await future

        await js.publish_async_completed()
        self.assertEqual(js.publish_async_pending(), 0)

        await js.add_stream(name="QUUX", subjects=["quux"])

        futures = [await js.publish_async("quux", b"bar:1") for i in range(0, 100)]

        await js.publish_async_completed()
        results = await asyncio.gather(*futures)

        self.assertEqual(js.publish_async_pending(), 0)

        for seq, result in enumerate(results, 1):
            self.assertEqual(result.stream, "QUUX")
            self.assertEqual(result.seq, seq)

        with pytest.raises(TooManyStalledMsgsError):
            publishes = [js.publish_async("quux", b"bar:1", wait_stall=0.0) for i in range(0, 100)]
            futures = await asyncio.gather(*publishes)
            results = await asyncio.gather(*futures)
            self.assertEqual(len(results), 100)

        publishes = [js.publish_async("quux", b"bar:1", wait_stall=1.0) for i in range(0, 1000)]
        futures = await asyncio.gather(*publishes)
        results = await asyncio.gather(*futures)
        self.assertEqual(len(results), 1000)

        await nc.close()

    @async_test
    async def test_publish_msg_ttl(self):
        """Test per-message TTL feature (requires NATS Server 2.11+)"""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("per-message TTL requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # Create stream with per-message TTL enabled
        await js.add_stream(name="TTL_TEST", subjects=["ttl.*"], allow_msg_ttl=True)

        # Publish message without TTL
        ack1 = await js.publish("ttl.normal", b"no ttl")
        assert ack1.stream == "TTL_TEST"
        assert ack1.seq == 1

        # Publish message with TTL using publish
        ack2 = await js.publish("ttl.short", b"with 2s ttl", msg_ttl=2.0)
        assert ack2.stream == "TTL_TEST"
        assert ack2.seq == 2

        # Publish message with TTL using publish_async
        future = await js.publish_async("ttl.async", b"async with 3s ttl", msg_ttl=3.0)
        ack3 = await future
        assert ack3.stream == "TTL_TEST"
        assert ack3.seq == 3

        # Verify all messages exist initially
        stream_info = await js.stream_info("TTL_TEST")
        assert stream_info.state.messages == 3
        assert stream_info.state.first_seq == 1
        assert stream_info.state.last_seq == 3

        # Wait for message with 2s TTL to expire
        await asyncio.sleep(2.5)

        # Check stream state - message with 2s TTL should be deleted
        stream_info = await js.stream_info("TTL_TEST")
        # After TTL expiration, we should have 2 messages remaining (one without TTL, one with 3s TTL)
        assert stream_info.state.messages == 2
        # The sequence range still reflects all published messages
        assert stream_info.state.first_seq == 1
        assert stream_info.state.last_seq == 3

        # Message without TTL should still exist
        msg = await js.get_msg("TTL_TEST", seq=ack1.seq)
        assert msg.data == b"no ttl"
        assert msg.seq == ack1.seq

        # Message with 2s TTL should be expired and raise NotFoundError
        with pytest.raises(NotFoundError):
            await js.get_msg("TTL_TEST", seq=ack2.seq)

        # Message with 3s TTL should still exist
        msg = await js.get_msg("TTL_TEST", seq=ack3.seq)
        assert msg.data == b"async with 3s ttl"
        assert msg.seq == ack3.seq

        # Wait for the 3s TTL message to also expire
        await asyncio.sleep(1.0)

        stream_info = await js.stream_info("TTL_TEST")
        # Now both TTL messages should be expired, leaving only 1 message (the one without TTL)
        assert stream_info.state.messages == 1
        assert stream_info.state.first_seq == 1
        assert stream_info.state.last_seq == 3

        # Only the message without TTL should remain accessible
        msg = await js.get_msg("TTL_TEST", seq=ack1.seq)
        assert msg.data == b"no ttl"

        with pytest.raises(NotFoundError):
            await js.get_msg("TTL_TEST", seq=ack3.seq)

        await nc.close()


@pytest.mark.asyncio
async def test_fetch_probe_does_not_linger():
    nc = NATS()
    nc.publish = mock.AsyncMock()
    js = nc.jetstream()
    subscription = mock.Mock()
    subscription._pending_queue = asyncio.Queue()
    subscription._pending_size = 0
    subscription._next_msg = mock.AsyncMock(
        side_effect=[
            Msg(nc, headers={nats.js.api.Header.STATUS: nats.js.api.StatusCode.NO_MESSAGES}),
            Msg(nc, data=b"one"),
            Msg(nc, data=b"two"),
        ]
    )
    sub = js.PullSubscription(js, subscription, "STREAM", "CONSUMER", b"inbox")

    msgs = await sub.fetch(2, timeout=1, heartbeat=0.1)

    assert [msg.data for msg in msgs] == [b"one", b"two"]
    probe = json.loads(nc.publish.call_args_list[0].args[1])
    assert probe == {"batch": 2, "no_wait": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("heartbeat", [0.05, 0.4])
async def test_fetch_lingering_heartbeat_fits_remaining_deadline(heartbeat):
    nc = NATS()
    nc.publish = mock.AsyncMock()
    js = nc.jetstream()
    subscription = mock.Mock()
    subscription._pending_queue = asyncio.Queue()
    subscription._pending_size = 0
    subscription._next_msg = mock.AsyncMock(
        side_effect=[
            Msg(nc, headers={nats.js.api.Header.STATUS: nats.js.api.StatusCode.NO_MESSAGES}),
            Msg(nc, data=b"one"),
            Msg(nc, data=b"two"),
        ]
    )
    sub = js.PullSubscription(js, subscription, "STREAM", "CONSUMER", b"inbox")

    with mock.patch.object(type(js), "_time_until", return_value=0.25):
        msgs = await sub.fetch(2, timeout=1, heartbeat=heartbeat)

    assert [msg.data for msg in msgs] == [b"one", b"two"]
    request = json.loads(nc.publish.call_args_list[1].args[1])
    assert request["expires"] == 249_900_000
    assert 0 < request["idle_heartbeat"] * 2 <= request["expires"]
    if heartbeat == 0.05:
        assert request["idle_heartbeat"] == 50_000_000


class PullSubscribeTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_pull_consumer_request_limits(self):
        nc = NATS()
        await nc.connect("nats://127.0.0.1:4222")
        try:
            js = nc.jetstream()
            await js.add_stream(name="REQUEST_LIMITS", subjects=["request.limits"])
            sub = await js.pull_subscribe(
                "request.limits",
                "worker",
                config=nats.js.api.ConsumerConfig(max_batch=2, max_expires=1.5, max_bytes=1024),
            )
            info = await js.consumer_info("REQUEST_LIMITS", "worker")
            assert info.config.max_batch == 2
            assert info.config.max_expires == 1.5
            assert info.config.max_bytes == 1024

            for request, description in (
                ({"batch": 3, "expires": 1_000_000_000}, "Exceeded MaxRequestBatch"),
                ({"batch": 1, "expires": 2_000_000_000}, "Exceeded MaxRequestExpires"),
                ({"batch": 1, "expires": 1_000_000_000, "max_bytes": 2048}, "Exceeded MaxRequestMaxBytes"),
            ):
                response = await nc.request(
                    "$JS.API.CONSUMER.MSG.NEXT.REQUEST_LIMITS.worker", json.dumps(request).encode(), timeout=1
                )
                assert response.headers["Status"] == "409"
                assert response.headers["Description"].startswith(description)

            await js.publish("request.limits", b"within limits")
            messages = await sub.fetch(batch=1, timeout=1)
            assert [message.data for message in messages] == [b"within limits"]
            await messages[0].ack_sync()
        finally:
            await nc.close()

    @async_test
    async def test_pull_subscribe_uses_config_name(self):
        nc = await nats.connect()
        js = nc.jetstream()
        await js.add_stream(name="pname", subjects=["pname"])

        config = nats.js.api.ConsumerConfig(name="myconsumer")
        sub = await js.pull_subscribe("pname", config=config)
        info = await sub.consumer_info()
        assert info.name == "myconsumer"
        assert info.config.durable_name is None

        await js.publish("pname", b"hello")
        msgs = await sub.fetch(1)
        assert msgs[0].metadata.consumer == "myconsumer"

        await nc.close()

    @async_test
    async def test_auto_create_consumer(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        await js.add_stream(name="TEST2", subjects=["a1", "a2", "a3", "a4"])

        for i in range(1, 10):
            await js.publish("a1", f"a1:{i}".encode())

        # Should use a2 as the filter subject and receive a subset.
        sub = await js.pull_subscribe("a2", "auto")
        await js.publish("a2", b"one")

        for i in range(10, 20):
            await js.publish("a3", f"a3:{i}".encode())

        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"one"

        # Getting another message should timeout for the a2 subject.
        with pytest.raises(TimeoutError):
            await sub.fetch(1, timeout=1)

        # Customize consumer config.
        sub = await js.pull_subscribe("a2", "auto2", config=nats.js.api.ConsumerConfig(max_waiting=10))
        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"one"

        info = await js.consumer_info("TEST2", "auto2")
        assert info.config.max_waiting == 10

        sub = await js.pull_subscribe("a3", "auto3")
        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"a3:10"

        # Getting all messages from stream.
        sub = await js.pull_subscribe("", "all")
        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"a1:1"

        for _ in range(2, 10):
            msgs = await sub.fetch(1)
            msg = msgs[0]
            await msg.ack()

        # subject a2
        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"one"

        # subject a3
        msgs = await sub.fetch(1)
        msg = msgs[0]
        await msg.ack()
        assert msg.data == b"a3:10"

        await nc.close()
        await asyncio.sleep(1)

    @async_test
    async def test_drain_after_fetch_discards_a_late_status_reply(self):
        for batch in (1, 10):
            nc = NATS()
            await nc.connect(drain_timeout=2)

            js = nc.jetstream()
            stream = f"TESTDRAIN{batch}"
            await js.add_stream(name=stream, subjects=[f"drain.{batch}"])
            sub = await js.pull_subscribe(f"drain.{batch}", f"durable-drain-{batch}")

            # Times out on the empty stream; the server's reply to the
            # lingering request arrives after fetch has given up.
            with pytest.raises(TimeoutError):
                await sub.fetch(batch, timeout=0.5)
            await asyncio.sleep(1)

            # The next fetch discards that reply from the pending queue.
            await js.publish(f"drain.{batch}", b"one")
            msgs = await sub.fetch(batch, timeout=0.5)
            for msg in msgs:
                await msg.ack()

            start = time.monotonic()
            await nc.drain()
            assert time.monotonic() - start < 1, f"drain waited for drain_timeout with batch={batch}"

    @async_test
    async def test_fetch_one(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="TEST1", subjects=["foo.1", "bar"])

        ack = await js.publish("foo.1", "Hello from NATS!".encode())
        assert ack.stream == "TEST1"
        assert ack.seq == 1

        # Bind to the consumer that is already present.
        sub = await js.pull_subscribe("foo.1", "dur")
        msgs = await sub.fetch(1)
        for msg in msgs:
            await msg.ack()

        msg = msgs[0]
        assert msg.metadata.sequence.stream == 1
        assert msg.metadata.sequence.consumer == 1
        assert datetime.datetime.now(datetime.timezone.utc) > msg.metadata.timestamp
        assert msg.metadata.num_pending == 0
        assert msg.metadata.num_delivered == 1

        with pytest.raises(asyncio.TimeoutError):
            await sub.fetch(timeout=1)

        for i in range(0, 10):
            await js.publish("foo.1", f"i:{i}".encode(), headers={"hello": "world"})

        # nak
        msgs = await sub.fetch()
        msg = msgs[0]

        info = await js.consumer_info("TEST1", "dur", timeout=1)
        assert msg.header == {"hello": "world"}

        await msg.nak()

        info = await js.consumer_info("TEST1", "dur", timeout=1)
        assert info.stream_name == "TEST1"
        assert info.num_ack_pending == 1
        assert info.num_redelivered == 0

        # in_progress
        msgs = await sub.fetch()
        for msg in msgs:
            await msg.in_progress()

        # term
        msgs = await sub.fetch()
        for msg in msgs:
            await msg.term()

        await asyncio.sleep(1)
        info = await js.consumer_info("TEST1", "dur", timeout=1)
        assert info.num_ack_pending == 1
        assert info.num_redelivered == 1

        await nc.close()

    @async_test
    async def test_fetch_one_wait_forever(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="TEST111", subjects=["foo.111"])

        ack = await js.publish("foo.111", "Hello from NATS!".encode())
        assert ack.stream == "TEST111"
        assert ack.seq == 1

        # Bind to the consumer that is already present.
        sub = await js.pull_subscribe("foo.111", "dur")
        msgs = await sub.fetch(1, None)
        for msg in msgs:
            await msg.ack()

        msg = msgs[0]
        assert msg.metadata.sequence.stream == 1
        assert msg.metadata.sequence.consumer == 1
        assert datetime.datetime.now(datetime.timezone.utc) > msg.metadata.timestamp
        assert msg.metadata.num_pending == 0
        assert msg.metadata.num_delivered == 1

        received = False

        async def f():
            nonlocal received
            await sub.fetch(1, None)
            received = True

        task = asyncio.create_task(f())
        assert received is False
        await asyncio.sleep(1)
        assert received is False
        await asyncio.sleep(1)
        await js.publish("foo.111", b"Hello from NATS!")
        await task
        assert received

    @async_test
    async def test_add_pull_consumer_via_jsm(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="events", subjects=["events.a"])
        await js.add_consumer(
            "events",
            durable_name="a",
            deliver_policy=nats.js.api.DeliverPolicy.ALL,
            max_deliver=20,
            max_waiting=512,
            max_ack_pending=1024,
            filter_subject="events.a",
        )
        await js.publish("events.a", b"hello world")
        sub = await js.pull_subscribe_bind("a", stream="events")
        msgs = await sub.fetch(1)
        for msg in msgs:
            await msg.ack()
        info = await js.consumer_info("events", "a")
        assert 0 == info.num_pending

    @async_test
    async def test_pull_subscribe_bind_custom_inbox_prefix(self):
        """Test that pull_subscribe_bind respects custom inbox_prefix from connection."""
        nc = NATS()
        await nc.connect(inbox_prefix="_INBOX_custom")

        js = nc.jetstream()

        # Create stream and consumer
        await js.add_stream(name="events", subjects=["events.test"])
        await js.add_consumer(
            "events",
            durable_name="test_consumer",
            deliver_policy=nats.js.api.DeliverPolicy.ALL,
            filter_subject="events.test",
        )

        # Publish a message
        await js.publish("events.test", b"hello")

        # pull_subscribe_bind should use the custom inbox prefix by default
        sub = await js.pull_subscribe_bind("test_consumer", stream="events")

        # Verify the deliver subject uses the custom prefix
        assert sub._deliver.startswith("_INBOX_custom."), (
            f"Expected deliver subject to start with '_INBOX_custom.' but got: {sub._deliver}"
        )

        # Verify functionality still works
        msgs = await sub.fetch(1)
        assert len(msgs) == 1
        assert msgs[0].data == b"hello"
        await msgs[0].ack()

        await nc.close()

    async def _fetch_across_server_restart(self, batch, timeout):
        # The server does not keep pull requests across a restart, so a pending
        # fetch must give up when the connection is lost instead of waiting for
        # its whole timeout (or forever with timeout=None), see #504.
        nc = NATS()
        await nc.connect(reconnect_time_wait=0.2, max_reconnect_attempts=-1)
        js = nc.jetstream()

        await js.add_stream(name="RESTART", subjects=["restart"])
        sub = await js.pull_subscribe("restart", "dur")

        fetch = asyncio.create_task(sub.fetch(batch, timeout=timeout))
        await asyncio.sleep(0.5)
        assert not fetch.done()

        srv = self.server_pool[0]
        srv.stop()
        start_natsd(srv)

        with pytest.raises(FetchDisconnectedError):
            await asyncio.wait_for(fetch, 5)

        # A new fetch after the reconnect sends a new pull request.
        for i in range(batch):
            await js.publish("restart", f"msg-{i}".encode(), timeout=5)
        msgs = await sub.fetch(batch, timeout=5)
        assert [msg.data for msg in msgs] == [f"msg-{i}".encode() for i in range(batch)]

        await nc.close()

    @async_long_test
    async def test_fetch_one_wait_forever_server_restart(self):
        await self._fetch_across_server_restart(1, None)

    @async_long_test
    async def test_fetch_one_server_restart(self):
        await self._fetch_across_server_restart(1, 60)

    @async_long_test
    async def test_fetch_n_server_restart(self):
        await self._fetch_across_server_restart(3, 60)

    @async_long_test
    async def test_fetch_n(self):
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 9:
            pytest.skip("needs to run at least on v2.9.0")

        js = nc.jetstream()
        await js.add_stream(name="TESTN", subjects=["a", "b", "c"])

        for i in range(0, 10):
            await js.publish("a", f"i:{i}".encode())

        sub = await js.pull_subscribe(
            "a",
            "durable-1",
            config=nats.js.api.ConsumerConfig(max_waiting=3),
        )
        info = await sub.consumer_info()
        assert info.config.max_waiting == 3

        # 10 messages
        # -5 fetched
        # -----------
        #  5 pending
        msgs = await sub.fetch(5)
        assert len(msgs) == 5

        i = 0
        for msg in msgs:
            assert msg.data == f"i:{i}".encode()
            await msg.ack()
            i += 1
        info = await sub.consumer_info()
        assert info.num_pending == 5

        # 5 messages
        # -10 fetched
        # -----------
        #  5 pending
        msgs = await sub.fetch(10, timeout=0.5)
        assert len(msgs) == 5

        i = 5
        for msg in msgs:
            assert msg.data == f"i:{i}".encode()
            await msg.ack_sync()
            i += 1

        info = await sub.consumer_info()
        assert info.num_ack_pending == 0
        assert info.num_redelivered == 0
        assert info.delivered.stream_seq == 10
        assert info.delivered.consumer_seq == 10
        assert info.ack_floor.stream_seq == 10
        assert info.ack_floor.consumer_seq == 10
        assert info.num_pending == 0

        # 1 message
        # -1 fetched
        # ----------
        # 0 pending
        # 1 ack pending
        await js.publish("a", b"i:11")
        msgs = await sub.fetch(2, timeout=0.5)

        # Leave this message unacked.
        msg = msgs[0]
        unacked_msg = msg

        assert msg.data == b"i:11"
        info = await sub.consumer_info()
        assert info.num_waiting < 2
        assert info.num_pending == 0
        assert info.num_ack_pending == 1

        inflight = []
        inflight.append(msg)

        # +1 message
        #  1 extra from before but request has expired so does not count.
        # +1 ack pending since previous message not acked.
        # +1 pending to be consumed.
        await js.publish("a", b"i:12")

        # Inspect the internal buffer which should be a 408 at this point.
        try:
            msg = await sub._sub.next_msg(timeout=0.5)
            assert msg.headers["Status"] == "408"
        except (nats.errors.TimeoutError, TypeError):
            pass

        info = await sub.consumer_info()
        assert info.num_waiting == 0
        assert info.num_pending == 1
        assert info.num_ack_pending == 1

        # Start background task that gathers messages.
        fut = asyncio.create_task(sub.fetch(3, timeout=2))
        await asyncio.sleep(0.5)
        await js.publish("a", b"i:13")
        await js.publish("a", b"i:14")

        # It should receive the first one that is available already only.
        msgs = await fut
        assert len(msgs) == 1
        for msg in msgs:
            await msg.ack_sync()

        info = await sub.consumer_info()
        assert info.num_ack_pending == 1
        assert info.num_redelivered == 0
        assert info.num_waiting == 0
        assert info.num_pending == 2
        assert info.delivered.stream_seq == 12
        assert info.delivered.consumer_seq == 12

        # Message 10 is the last message that got acked.
        assert info.ack_floor.stream_seq == 10
        assert info.ack_floor.consumer_seq == 10

        # Unacked last message so that ack floor is updated.
        await unacked_msg.ack_sync()

        info = await sub.consumer_info()
        assert info.num_pending == 2
        assert info.ack_floor.stream_seq == 12
        assert info.ack_floor.consumer_seq == 12

        # No messages at this point.
        msgs = await sub.fetch(1, timeout=0.5)
        self.assertEqual(msgs[0].data, b"i:13")

        msgs = await sub.fetch(1, timeout=0.5)
        self.assertEqual(msgs[0].data, b"i:14")

        with pytest.raises(TimeoutError):
            await sub.fetch(1, timeout=0.5)

        with pytest.raises(nats.errors.Error):
            await sub.fetch(1, timeout=0.5)

        # Max waiting is 3 so it should be stuck at 2 but consumer_info resets this.
        info = await sub.consumer_info()
        assert info.num_waiting <= 1
        await nc.close()

    @async_test
    async def test_fetch_max_waiting_fetch_one(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="TEST3", subjects=["max"])

        sub = await js.pull_subscribe(
            "max",
            "example",
            config=nats.js.api.ConsumerConfig(max_waiting=3),
        )
        results = await asyncio.gather(
            sub.fetch(1, timeout=1),
            sub.fetch(1, timeout=1),
            sub.fetch(1, timeout=1),
            sub.fetch(1, timeout=1),
            sub.fetch(1, timeout=1),
            return_exceptions=True,
        )

        for e in results:
            if isinstance(e, asyncio.TimeoutError):
                continue
            else:
                assert isinstance(e, APIError)
                break

        # info = await js.consumer_info("TEST3", "example")
        # assert info.num_waiting == 0

        for i in range(0, 10):
            await js.publish("max", b"foo")

        async def pub():
            while True:
                await js.publish("max", b"foo")
                await asyncio.sleep(0)

        producer = asyncio.create_task(pub())

        async def cb():
            future = await asyncio.gather(
                sub.fetch(1, timeout=1),
                sub.fetch(512, timeout=1),
                sub.fetch(512, timeout=1),
                sub.fetch(1, timeout=1),
                sub.fetch(1, timeout=1),
                sub.fetch(1, timeout=1),
                sub.fetch(1, timeout=1),
                return_exceptions=True,
            )
            for e in future:
                if isinstance(e, (asyncio.TimeoutError, APIError)):
                    continue

        tasks = []
        for _ in range(0, 100):
            task = asyncio.create_task(cb())
            tasks.append(task)
            await asyncio.sleep(0)

        for task in tasks:
            await task

        producer.cancel()

        await nc.close()

    @async_test
    async def test_fetch_max_waiting_fetch_n(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="TEST31", subjects=["max"])

        sub = await js.pull_subscribe(
            "max",
            "example",
            config=nats.js.api.ConsumerConfig(max_waiting=3),
        )
        results = await asyncio.gather(
            sub.fetch(2, timeout=1),
            sub.fetch(2, timeout=1),
            sub.fetch(2, timeout=1),
            sub.fetch(2, timeout=1),
            sub.fetch(2, timeout=1),
            return_exceptions=True,
        )

        for e in results:
            if isinstance(e, asyncio.TimeoutError):
                continue
            elif isinstance(e, APIError):
                raise e

        # info = await js.consumer_info("TEST31", "example")
        # assert info.num_waiting == 0
        await nc.close()

    @async_long_test
    async def test_fetch_concurrent(self):
        nc = await nats.connect()
        js = nc.jetstream()

        await js.add_stream(name="TESTN10", subjects=["a", "b", "c"])

        async def go_publish():
            i = 0
            while True:
                payload = f"{i}".encode()
                await js.publish("a", payload)
                i += 1
                await asyncio.sleep(0.01)

        task = asyncio.create_task(go_publish())

        sub = await js.pull_subscribe(
            "a",
            "durable-1",
            config=nats.js.api.ConsumerConfig(max_waiting=3),
        )
        info = await sub.consumer_info()
        assert info.config.max_waiting == 3

        start_time = time.monotonic()
        errors = []
        m = {}
        while True:
            a = time.monotonic() - start_time
            if a > 2:  # seconds
                break
            try:
                results = await asyncio.gather(
                    sub.fetch(2, timeout=1),
                    sub.fetch(2, timeout=1),
                    sub.fetch(2, timeout=1),
                    sub.fetch(2, timeout=1),
                    sub.fetch(2, timeout=1),
                    sub.fetch(2, timeout=1),
                    # return_exceptions=True,
                )
                for batch in results:
                    for msg in batch:
                        m[int(msg.data.decode())] = msg
                        assert msg.header is None
            except Exception as e:
                errors.append(e)
        for e in errors:
            if isinstance(e, asyncio.TimeoutError):
                continue
            else:
                # There should be no API level errors on fetch,
                # only timeouts or messages.
                raise e
        task.cancel()

        await nc.close()

    @async_long_test
    async def test_fetch_headers(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()

        await js.add_stream(name="test-nats", subjects=["test.nats.1"])
        await js.publish("test.nats.1", b"first_msg", headers={"": ""})
        sub = await js.pull_subscribe("test.nats.1", "durable")
        msgs = await sub.fetch(1)
        assert msgs[0].header == None

        msg = await js.get_msg("test-nats", 1)
        assert msgs[0].header == None

        # NOTE: Keys with embedded spaces are rejected client-side.
        with pytest.raises(nats.errors.BadHeaderError):
            await js.publish(
                "test.nats.1",
                b"second_msg",
                headers={
                    "  AAA AAA AAA  ": "               ",
                    " B B B ": "                       ",
                },
            )

        # NOTE: Surrounding whitespace is trimmed from keys and values.
        await js.publish(
            "test.nats.1",
            b"second_msg",
            headers={
                "  AAA-AAA-AAA  ": "     a          ",
                "  AAA-BBB-AAA  ": "               ",
            },
        )
        msgs = await sub.fetch(1)
        assert msgs[0].header["AAA-AAA-AAA"] == "a"
        assert msgs[0].header["AAA-BBB-AAA"] == ""

        msg = await js.get_msg("test-nats", 2)
        assert msg.header["AAA-AAA-AAA"] == "a"
        assert msg.header["AAA-BBB-AAA"] == ""

        if not parse_email:
            await nc.close()
            return

        await js.publish(
            "test.nats.1",
            b"third_msg",
            headers={
                "  AAA-BBB-AAA  ": "     b          ",
            },
        )
        msgs = await sub.fetch(1)
        assert msgs[0].header == {"AAA-BBB-AAA": "b"}

        msg = await js.get_msg("test-nats", 3)
        assert msg.header == {"AAA-BBB-AAA": "b"}

        await nc.close()

    @async_test
    async def test_pull_subscribe_limits(self):
        nc = NATS()

        errors = []
        overflow_received = asyncio.Event()

        async def error_cb(err):
            errors.append(err)
            if len(errors) == 50:
                overflow_received.set()

        await nc.connect(error_cb=error_cb)

        js = nc.jetstream()
        await js.add_stream(name="TEST2", subjects=["a1", "a2", "a3", "a4"])

        for i in range(1, 10):
            await js.publish("a1", f"a1:{i}".encode())

        # Shorter msgs limit, and disable bytes limit to not get slow consumers.
        sub = await js.pull_subscribe(
            "a3",
            "auto",
            pending_msgs_limit=50,
            pending_bytes_limit=-1,
        )
        for i in range(0, 100):
            await js.publish("a3", b"test")

        # Let all 100 messages reach the 50-message buffer before draining it.
        # Concurrent draining can make a fetch return more than the buffer limit.
        next_msg = sub._next_msg

        async def next_msg_after_delivery(timeout, connection_lost):
            await asyncio.wait_for(overflow_received.wait(), timeout=timeout)
            return await next_msg(timeout, connection_lost)

        with mock.patch.object(sub, "_next_msg", side_effect=next_msg_after_delivery):
            msgs = await sub.fetch(100, timeout=1)
        i = 0
        for msg in msgs:
            i += 1
            await asyncio.sleep(0)
            await msg.ack()
        assert len(msgs) == 50
        assert len(errors) == 50
        assert all(isinstance(err, SlowConsumerError) for err in errors)
        assert sub.pending_msgs == 0
        assert sub.pending_bytes == 0

        # Infinite queue and pending bytes.
        sub = await js.pull_subscribe(
            "a3",
            "two",
            pending_msgs_limit=-1,
            pending_bytes_limit=-1,
        )
        msgs = await sub.fetch(100, timeout=1)
        for msg in msgs:
            await msg.ack()
        assert len(msgs) <= 100
        assert sub.pending_msgs == 0
        assert sub.pending_bytes == 0

        # Consumer has a single message pending but none in buffer.
        await js.publish("a3", b"last message")
        info = await sub.consumer_info()
        assert info.num_pending == 1
        assert sub.pending_msgs == 0

        # Remove interest
        await sub.unsubscribe()
        with pytest.raises(TimeoutError):
            await sub.fetch(1, timeout=1)

        # The pending message is still there, but not possible to consume.
        info = await sub.consumer_info()
        assert info.num_pending == 1

        await nc.close()

    @async_test
    async def test_fetch_cancelled_errors_raised(self):
        import tracemalloc

        tracemalloc.start()

        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="test", subjects=["test.a"])
        await js.add_consumer(
            "test",
            durable_name="a",
            deliver_policy=nats.js.api.DeliverPolicy.ALL,
            max_deliver=20,
            max_waiting=512,
            max_ack_pending=1024,
            filter_subject="test.a",
        )

        sub = await js.pull_subscribe("test.a", "test", stream="test")

        with self.assertRaises(asyncio.CancelledError):

            async def wait_for_mock(future, _):
                # Avoid RuntimeWarning: coroutine 'Queue.get' was never awaited
                future.close()
                raise asyncio.CancelledError

            with mock.patch("asyncio.wait_for", wait_for_mock):
                await sub.fetch(batch=1, timeout=0.1)

        await nc.close()

    @async_test
    async def test_fetch_being_cancelled_early(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        await js.add_stream(name="test", subjects=["test.a"])
        sub = await js.pull_subscribe("test.a", "test", stream="test")

        task = asyncio.create_task(sub.fetch())

        # Allow "task" to reach the point where it has just finished calling
        # asyncio.create_task() inside nats.client.Subscription.next_msg().
        await asyncio.sleep(0)

        # Cancel the call to sub.fetch() to provoke issue #646.
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        await nc.close()

    @async_test
    async def test_ephemeral_pull_subscribe(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        subject = "TEST_EPHEMERAL"
        await js.add_stream(name=subject, subjects=["a1", "a2", "a3", "a4"])

        for i in range(1, 10):
            await js.publish("a1", f"a1:{i}".encode())

        with pytest.raises(NotFoundError):
            await js.pull_subscribe("a0")

        sub = await js.pull_subscribe("a1")
        msgs = await sub.fetch(1)
        for msg in msgs:
            await msg.ack()
        cinfo = await sub.consumer_info()
        self.assertTrue(cinfo.config.name != None)
        self.assertTrue(cinfo.config.durable_name == None)
        await nc.close()

    @async_test
    async def test_consumer_with_multiple_filters(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        # Create stream.
        await jsm.add_stream(name="ctests", subjects=["a", "b", "c.>"])
        await js.publish("a", b"A")
        await js.publish("b", b"B")
        await js.publish("c.d", b"CD")
        await js.publish("c.d.e", b"CDE")

        # Create ephemeral pull consumer with a name.
        stream_name = "ctests"
        consumer_name = "multi"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            ack_policy="explicit",
            filter_subjects=["a", "b", "c.d.e"],
            durable_name=consumer_name,  # must be the same as name
        )
        assert cinfo.config.name == consumer_name

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"A"
        ok = await msgs[0].ack_sync()
        assert ok

        msgs = await sub.fetch(1)
        assert msgs[0].data == b"B"
        ok = await msgs[0].ack_sync()
        assert ok

        msgs = await sub.fetch(1)
        assert msgs[0].data == b"CDE"
        ok = await msgs[0].ack_sync()
        assert ok

    @async_long_test
    async def test_add_consumer_with_backoff(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="events", subjects=["events.>"])
        await js.add_consumer(
            "events",
            durable_name="a",
            max_deliver=3,  # has to be greater than length as backoff array.
            max_waiting=1,
            backoff=[1, 2],
            ack_wait=999999,  # ignored once using backoff
            max_ack_pending=3,
            filter_subject="events.>",
        )
        for i in range(0, 3):
            await js.publish("events.%d" % i, b"i:%d" % i)

        sub = await js.pull_subscribe_bind("a", stream="events")
        events_prefix = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES."
        max_deliveries_events = []

        async def cb(msg):
            max_deliveries_events.append((time.monotonic(), msg))

        # gets delivered on the subject which then can be chopped.
        events = await nc.subscribe(f"{events_prefix}>", cb=cb)

        # Stop the loop once we get a timeout.
        received = []
        last_received = time.monotonic()
        while True:
            try:
                msgs = await sub.fetch(1, timeout=5)
                for msg in msgs:
                    if msg.subject == "events.0":
                        received.append((time.monotonic(), msg))
            except TimeoutError:
                # There should be no timeout as redeliveries should happen faster.
                break

        assert len(received) == 3
        first_received_time, first_msg = received[0]
        last_received_time, last_msg = received[2]

        # First backoff is 1s + Second backoff 2s == 3s
        assert round(last_received_time - first_received_time) == 3

        # Check that messages were removed from being pending.
        info = await js.consumer_info("events", "a")
        assert info.num_pending == 0

        # Confirm possible to unmarshal the consumer config.
        assert info.config.backoff == [1, 2]
        await nc.close()

    @async_long_test
    async def test_fetch_heartbeats(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="events", subjects=["events.>"])
        await js.add_consumer(
            "events",
            durable_name="a",
            max_deliver=2,
            max_waiting=5,
            ack_wait=30,
            max_ack_pending=5,
            filter_subject="events.>",
        )
        sub = await js.pull_subscribe_bind("a", stream="events")

        with pytest.raises(nats.js.errors.FetchTimeoutError):
            await sub.fetch(1, timeout=1, heartbeat=0.1)

        with pytest.raises(asyncio.TimeoutError):
            await sub.fetch(1, timeout=1, heartbeat=0.1)

        with pytest.raises(nats.errors.TimeoutError):
            await sub.fetch(1, timeout=1, heartbeat=0.1)

        for i in range(0, 15):
            await js.publish("events.%d" % i, b"i:%d" % i)

        # Fetch(n)
        msgs = await sub.fetch(5, timeout=5, heartbeat=0.1)
        assert len(msgs) == 5
        for msg in msgs:
            await msg.ack_sync()
        info = await js.consumer_info("events", "a")
        assert info.num_pending == 10

        # Fetch(1)
        msgs = await sub.fetch(1, timeout=1, heartbeat=0.1)
        assert len(msgs) == 1
        for msg in msgs:
            await msg.ack_sync()

        # Receive some messages.
        msgs = await sub.fetch(20, timeout=2, heartbeat=0.1)
        for msg in msgs:
            await msg.ack_sync()
        msgs = await sub.fetch(4, timeout=2, heartbeat=0.1)
        for msg in msgs:
            await msg.ack_sync()

        # Check that messages were removed from being pending.
        info = await js.consumer_info("events", "a")
        assert info.num_pending == 0

        # Ask for more messages but there aren't any.
        with pytest.raises(nats.js.errors.FetchTimeoutError):
            await sub.fetch(4, timeout=1, heartbeat=0.1)

        with pytest.raises(asyncio.TimeoutError):
            msgs = await sub.fetch(4, timeout=1, heartbeat=0.1)

        with pytest.raises(nats.errors.TimeoutError):
            msgs = await sub.fetch(4, timeout=1, heartbeat=0.1)

        with pytest.raises(nats.js.errors.APIError) as err:
            await sub.fetch(1, timeout=1, heartbeat=0.5)
        assert err.value.description == "Bad Request - heartbeat value too large"

        # Example of catching fetch timeout instead first.
        got_fetch_timeout = False
        got_io_timeout = False
        try:
            await sub.fetch(1, timeout=1, heartbeat=0.2)
        except nats.js.errors.FetchTimeoutError:
            got_fetch_timeout = True
        except nats.errors.TimeoutError:
            got_io_timeout = True
        assert got_fetch_timeout == True
        assert got_io_timeout == False

        got_fetch_timeout = False
        got_io_timeout = False
        try:
            await sub.fetch(1, timeout=1, heartbeat=0.2)
        except nats.errors.TimeoutError:
            got_io_timeout = True
        except nats.js.errors.FetchTimeoutError:
            got_fetch_timeout = True
        assert got_fetch_timeout == False
        assert got_io_timeout == True

        await nc.close()

    @async_long_test
    async def test_fetch_no_orphan_on_timeout(self):
        """
        fetch() must not leave an orphaned pull request on the server when it
        times out.

        When the server's 408 REQUEST_TIMEOUT (sent at expires = timeout -
        100µs) arrives before Python's asyncio timer fires, _fetch_n sends a
        second "lingering" pull request with the full original expires and then
        immediately abandons it as the asyncio timer fires.  That lingering
        remains on the server as an orphan.

        On the next fetch() call the server has two outstanding pull requests.
        NATS routes incoming messages to the oldest one — the orphan.  The
        current fetch()'s probe sees no delivery and must wait for its own
        expires to elapse (~timeout seconds) before returning the one message
        it already holds in hand.
        """
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        await js.add_stream(name="TEST_ORPHAN", subjects=["orphan.>"])
        sub = await js.pull_subscribe("orphan.>", "durable-orphan")

        # First fetch on an empty stream with a short timeout.  The server's
        # 408 (sent at expires = 100ms - 100µs) arrives before Python's asyncio
        # timer, causing _fetch_n to send an orphaned lingering pull request
        # that remains on the server after the client times out.
        try:
            await sub.fetch(100, timeout=0.1)
        except (nats.errors.TimeoutError, asyncio.TimeoutError):
            pass

        # Start a new fetch, then publish one message after a brief pause.
        # Without the fix the orphan captures the message and the current
        # fetch's probe must wait out its full timeout (~3 s) before returning.
        # With the fix no orphan exists and the message is returned promptly.
        fetch_task = asyncio.create_task(sub.fetch(100, timeout=3.0))
        await asyncio.sleep(0.05)

        await js.publish("orphan.test", b"hello")
        t0 = time.monotonic()
        msgs = await fetch_task
        elapsed = time.monotonic() - t0

        assert len(msgs) == 1
        assert msgs[0].data == b"hello"
        for msg in msgs:
            await msg.ack()

        assert elapsed < 1.0, (
            f"fetch() returned {elapsed:.3f}s after publish — expected < 1s. "
            "An orphaned pull request likely captured the message, forcing the "
            "current fetch to stall until the probe's own expires elapsed."
        )

        await nc.close()

    @async_long_test
    async def test_fetch_returns_promptly_with_pending_queue_messages(self):
        """
        fetch() must return promptly when messages are already buffered in
        the subscription's internal pending queue before fetch() is called.

        _fetch_n drains _pending_queue first, then sends a no_wait probe for
        the remaining batch slots.  If the probe includes an `expires` field,
        NATS server 2.12.6 ignores no_wait and treats the request as a
        lingering pull, blocking for the full expires duration even though the
        message was already collected during the drain step.
        """
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        await js.add_stream(name="TEST_DRAIN", subjects=["drain.>"])
        sub = await js.pull_subscribe("drain.>", "durable-drain")

        # Publish a message, then deliver it into the subscription's
        # _pending_queue via a direct no_wait probe — bypassing _fetch_n so
        # the message is already buffered before fetch() is called.
        await js.publish("drain.test", b"hello")
        await sub._nc.publish(
            sub._nms,
            json.dumps({"batch": 1, "no_wait": True}).encode(),
            sub._deliver,
        )
        await asyncio.sleep(0.1)

        assert not sub._sub._pending_queue.empty(), "message did not arrive in _pending_queue — test setup failed"

        # fetch() should drain the queued message and return without waiting
        # for the no_wait probe's expires to elapse (~5 s).
        t0 = time.monotonic()
        msgs = await sub.fetch(100, timeout=5.0)
        elapsed = time.monotonic() - t0

        assert len(msgs) == 1
        assert msgs[0].data == b"hello"
        for msg in msgs:
            await msg.ack()

        assert elapsed < 1.0, (
            f"fetch() took {elapsed:.3f}s to return a message that was already "
            "in _pending_queue; expected < 1s. The no_wait probe likely included "
            "an `expires` field that caused the server to treat it as a lingering "
            "pull, blocking until the probe timed out."
        )

        await nc.close()

    @async_long_test
    async def test_fetch_collects_server_messages_alongside_pending_queue(self):
        """
        fetch() must collect messages from both _pending_queue and the server
        in a single call.

        If the drain step picks up messages from _pending_queue and then
        returns immediately without sending the no_wait probe, any messages
        sitting in the stream on the server side are silently skipped until
        the next fetch() call.
        """
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()
        await js.add_stream(name="TEST_DRAIN2", subjects=["drain2.>"])
        sub = await js.pull_subscribe("drain2.>", "durable-drain2")

        # Publish two messages.
        await js.publish("drain2.test", b"msg-a")
        await js.publish("drain2.test", b"msg-b")

        # Deliver only the first message into _pending_queue via a direct
        # no_wait probe, bypassing _fetch_n.  msg-b remains on the server.
        await sub._nc.publish(
            sub._nms,
            json.dumps({"batch": 1, "no_wait": True}).encode(),
            sub._deliver,
        )
        await asyncio.sleep(0.1)

        assert not sub._sub._pending_queue.empty(), "msg-a did not arrive in _pending_queue — test setup failed"

        # fetch() should drain msg-a from the queue AND collect msg-b from
        # the server via the no_wait probe, returning both in one call.
        msgs = await sub.fetch(100, timeout=2.0)

        assert len(msgs) == 2, (
            f"expected 2 messages (one from _pending_queue, one from server) "
            f"but got {len(msgs)}. fetch() likely returned after the drain step "
            "without sending the no_wait probe to the server."
        )
        for msg in msgs:
            await msg.ack()

        await nc.close()

    @async_long_test
    async def test_fetch_limits_pending_queue_to_batch(self):
        for queued, stale_status in ((2, False), (3, False), (3, True)):
            with self.subTest(queued=queued, stale_status=stale_status):
                nc = NATS()
                await nc.connect()
                try:
                    js = nc.jetstream()
                    stream = f"FETCH_LIMIT_{queued}_{int(stale_status)}"
                    await js.add_stream(name=stream, subjects=[stream])
                    sub = await js.pull_subscribe(
                        stream, "batch-limit", stream=stream, config=nats.js.api.ConsumerConfig(max_deliver=1)
                    )
                    if stale_status:
                        await nc.publish(sub._nms, json.dumps({"batch": 1, "no_wait": True}).encode(), sub._deliver)
                        await nc.flush()
                        for _ in range(100):
                            if sub._sub.pending_msgs == 1:
                                break
                            await asyncio.sleep(0.01)
                        self.assertEqual(sub._sub.pending_msgs, 1)

                    for payload in (b"first", b"second", b"third"):
                        await js.publish(stream, payload)
                    await nc.publish(sub._nms, json.dumps({"batch": queued, "no_wait": True}).encode(), sub._deliver)
                    await nc.flush()
                    for _ in range(100):
                        if sub._sub.pending_msgs == queued + int(stale_status):
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(sub._sub.pending_msgs, queued + int(stale_status))

                    with mock.patch.object(nc, "publish", wraps=nc.publish) as publish:
                        msgs = await sub.fetch(batch=2, timeout=1)
                    self.assertEqual([msg.data for msg in msgs], [b"first", b"second"])
                    publish.assert_not_called()
                    self.assertEqual(sub._sub.pending_msgs, queued - 2)
                    self.assertEqual(sub._sub.pending_bytes, len(b"third") if queued == 3 else 0)
                    for msg in msgs:
                        await msg.ack()

                    msgs = await sub.fetch(batch=1, timeout=1)
                    self.assertEqual([msg.data for msg in msgs], [b"third"])
                    await msgs[0].ack()
                finally:
                    await nc.close()

    @async_long_test
    async def test_subscribe_filter_subjects(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="events", subjects=["events.>"])

        sub = await js.pull_subscribe(
            "events.>",
            "filter",
            config=nats.js.api.ConsumerConfig(
                filter_subjects=["events.1", "events.2"],
            ),
        )
        for i in range(0, 15):
            await js.publish("events.%d" % i, b"i:%d" % i)
        msgs = await sub.fetch(20, timeout=5)
        assert len(msgs) == 2
        for msg in msgs:
            await msg.ack_sync()
        info = await js.consumer_info("events", "filter")
        assert info.num_pending == 0

        await nc.close()


class JSMTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_fetch_time(self):
        start_time = datetime.datetime.now(datetime.timezone.utc)
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        await js.add_stream(name="test-time", subjects=["test-time.nats.1"])
        await js.publish("test-time.nats.1", b"first_msg")
        msg = await js.get_msg("test-time", 1)
        assert isinstance(msg.time, datetime.datetime)
        assert msg.time < datetime.datetime.now(datetime.timezone.utc)
        assert msg.time >= start_time, msg.time - start_time
        await nc.close()

    @async_test
    async def test_stream_info_created_is_datetime(self):
        nc = await nats.connect()
        js = nc.jetstream()
        await js.add_stream(name="test-created", subjects=["test-created.>"])
        info = await js.stream_info("test-created")
        assert isinstance(info.created, datetime.datetime)
        assert info.created.tzinfo is not None
        await nc.close()

    @async_test
    async def test_stream_management(self):
        nc = NATS()
        await nc.connect()
        jsm = nc.jsm()

        acc = await jsm.account_info()
        assert isinstance(acc, nats.js.api.AccountInfo)

        # Create stream
        stream = await jsm.add_stream(name="hello", subjects=["hello", "world", "hello.>"])
        assert isinstance(stream, nats.js.api.StreamInfo)
        assert isinstance(stream.config, nats.js.api.StreamConfig)
        assert stream.config.name == "hello"
        assert isinstance(stream.state, nats.js.api.StreamState)

        # Create without name
        with pytest.raises(ValueError):
            await jsm.add_stream(subjects=["hello", "world", "hello.>"])
        # Create with config, but without name
        with pytest.raises(ValueError):
            await jsm.add_stream(nats.js.api.StreamConfig())
        # Create with config, name is provided as kwargs
        stream_with_name = await jsm.add_stream(nats.js.api.StreamConfig(), name="hi")
        assert stream_with_name.config.name == "hi"

        # Get info
        current = await jsm.stream_info("hello")
        stream.did_create = None
        current.cluster = None
        assert stream == current

        assert isinstance(current, nats.js.api.StreamInfo)
        assert isinstance(current.config, nats.js.api.StreamConfig)
        assert current.config.name == "hello"
        assert isinstance(current.state, nats.js.api.StreamState)
        assert isinstance(current.created, datetime.datetime)

        # Send messages
        producer = nc.jetstream()
        ack = await producer.publish("world", b"Hello world!")
        assert ack.stream == "hello"
        assert ack.seq == 1

        current = await jsm.stream_info("hello")
        assert current.state.messages == 1
        assert current.state.bytes == 47

        stream_config = current.config
        stream_config.subjects.append("extra")
        updated_stream = await jsm.update_stream(stream_config)
        assert updated_stream.config.subjects == ["hello", "world", "hello.>", "extra"]

        # Purge Stream
        is_purged = await jsm.purge_stream("hello")
        assert is_purged
        current = await jsm.stream_info("hello")
        assert current.state.messages == 0
        assert current.state.bytes == 0

        # Delete stream
        is_deleted = await jsm.delete_stream("hello")
        assert is_deleted

        # Not foundError since there is none
        with pytest.raises(NotFoundError):
            await jsm.stream_info("hello")

        await nc.close()

    @async_test
    async def test_consumer_management(self):
        nc = NATS()
        await nc.connect()
        jsm = nc.jsm()

        acc = await jsm.account_info()
        assert isinstance(acc, nats.js.api.AccountInfo)

        # Create stream.
        await jsm.add_stream(name="ctests", subjects=["a", "b", "c.>"])

        # Create durable consumer.
        cinfo = await jsm.add_consumer(
            "ctests",
            durable_name="dur",
            ack_policy="explicit",
        )

        # Fail with missing stream.
        with pytest.raises(NotFoundError) as err:
            await jsm.consumer_info("missing", "c")
        assert err.value.err_code == 10059

        # Get consumer, there should be no changes.
        current = await jsm.consumer_info("ctests", "dur")
        assert cinfo == current

        # Delete consumer.
        ok = await jsm.delete_consumer("ctests", "dur")
        assert ok

        # Consumer lookup should not be 404 now.
        with pytest.raises(NotFoundError) as err:
            await jsm.consumer_info("ctests", "dur")
        assert err.value.err_code == 10014

        # Create ephemeral consumer.
        cinfo = await jsm.add_consumer(
            "ctests",
            ack_policy="explicit",
            deliver_subject="asdf",
        )
        # Should not be empty.
        assert len(cinfo.name) > 0
        ok = await jsm.delete_consumer("ctests", cinfo.name)
        assert ok

        # Ephemeral no longer found after delete.
        with pytest.raises(NotFoundError):
            await jsm.delete_consumer("ctests", cinfo.name)

        await nc.close()

    @async_test
    async def test_jsm_get_msg_utf8_headers(self):
        nc = NATS()
        await nc.connect()
        try:
            js = nc.jetstream()
            jsm = nc.jsm()
            await js.add_stream(name="utf8-headers", subjects=["headers.utf8"], allow_direct=True)

            for value in ("ABC-123", "ABC£DEF", "Svågertorp", "東京"):
                headers = {
                    "X-Identifier": value,
                    "ascii": "bar",
                    "empty": "",
                    "colons": "a:b:c",
                    "encoded-word": "=?UTF-8?B?w6Q=?=",
                }
                ack = await js.publish("headers.utf8", b"payload", headers=headers)

                direct = await js.get_msg("utf8-headers", seq=ack.seq, direct=True)
                assert {key: direct.headers[key] for key in headers} == headers

                for manager in (js, jsm):
                    for lookup in ({"seq": ack.seq}, {"subject": "headers.utf8"}):
                        msg = await manager.get_msg("utf8-headers", **lookup)
                        assert msg.data == b"payload"
                        assert msg.headers == headers
                        assert json.loads(json.dumps(msg.headers)) == headers

            ack = await js.publish("headers.utf8", b"no headers")
            msg = await jsm.get_msg("utf8-headers", seq=ack.seq)
            assert msg.headers is None
        finally:
            await nc.close()

    @async_test
    async def test_jsm_get_delete_msg(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        # Create stream
        stream = await jsm.add_stream(name="foo", subjects=["foo.>"])

        await js.publish("foo.a.1", b"Hello", headers={"foo": "bar"})
        await js.publish("foo.b.1", b"World")
        await js.publish("foo.c.1", b"!!!")

        # GetMsg
        msg = await jsm.get_msg("foo", 2)
        assert msg.subject == "foo.b.1"
        assert msg.data == b"World"

        msg = await jsm.get_msg("foo", 3)
        assert msg.subject == "foo.c.1"
        assert msg.data == b"!!!"

        msg = await jsm.get_msg("foo", 1)
        assert msg.subject == "foo.a.1"
        assert msg.data == b"Hello"
        assert msg.headers["foo"] == "bar"
        assert msg.hdrs == "TkFUUy8xLjANCmZvbzogYmFyDQoNCg=="

        with pytest.raises(BadRequestError):
            await jsm.get_msg("foo", 0)

        # DeleteMsg
        stream_info = await jsm.stream_info("foo")
        assert stream_info.state.messages == 3

        ok = await jsm.delete_msg("foo", 2)
        assert ok

        stream_info = await jsm.stream_info("foo")
        assert stream_info.state.messages == 2

        msg = await jsm.get_msg("foo", 1)
        assert msg.data == b"Hello"

        # Deleted message should be gone now.
        with pytest.raises(NotFoundError):
            await jsm.get_msg("foo", 2)

        msg = await jsm.get_msg("foo", 3)
        assert msg.data == b"!!!"

        await nc.close()

    @async_test
    async def test_direct_get_no_responders(self):
        """Test that Direct Get returns no responders error instead of timing out when stream does not exist."""
        nc = await nats.connect()

        version = nc.connected_server_version
        if version.major == 2 and version.minor < 9:
            pytest.skip("Direct Get feature requires nats-server v2.9.0")

        js = nc.jetstream()

        # Test 1: Direct Get by sequence on non-existent stream
        # Should raise NoRespondersError (no responders available)
        with pytest.raises(nats.errors.NoRespondersError):
            await js.get_msg("NONEXISTENT_STREAM", seq=1, direct=True)

        # Test 2: Direct Get by subject on non-existent stream
        # Should raise NoRespondersError (no responders available)
        with pytest.raises(nats.errors.NoRespondersError):
            await js.get_msg("NONEXISTENT_STREAM", subject="test.subject", direct=True)

        # Test 3: Direct Get with next by subject on non-existent stream
        # Should raise NoRespondersError (no responders available)
        with pytest.raises(nats.errors.NoRespondersError):
            await js.get_msg("NONEXISTENT_STREAM", seq=1, next=True, subject="test.subject", direct=True)

        # Test 4: Verify that regular (non-direct) get_msg handles this properly
        # Non-direct API returns a proper 404 NotFoundError from the server
        with pytest.raises(NotFoundError):
            await js.get_msg("NONEXISTENT_STREAM", seq=1, direct=False)

        await nc.close()

    @async_test
    async def test_jsm_stream_management(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        await jsm.add_stream(name="foo")
        await jsm.add_stream(name="bar")
        await jsm.add_stream(name="quux")

        streams = await jsm.streams_info()

        expected = ["foo", "bar", "quux"]
        responses = []
        for stream in streams:
            responses.append(stream.config.name)

        for name in expected:
            assert name in responses

        await nc.close()

    @async_test
    async def test_jsm_stream_management_with_offset(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        for i in range(300):
            await jsm.add_stream(name=f"stream_{i}")

        streams_page_1 = await jsm.streams_info(offset=0)
        streams_page_2 = await jsm.streams_info(offset=256)

        assert len(streams_page_1) == 256
        assert len(streams_page_2) == 44

        await nc.close()

    @async_test
    async def test_jsm_consumer_management(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        await jsm.add_stream(name="hello", subjects=["hello"])

        durables = ["a", "b", "c"]

        subs = []
        for durable in durables:
            sub = await js.pull_subscribe("hello", durable)
            subs.append(sub)

        consumers = await jsm.consumers_info("hello")
        assert len(consumers) == 3

        expected = ["a", "b", "c"]
        responses = []
        for consumer in consumers:
            responses.append(consumer.config.durable_name)

        for name in expected:
            assert name in responses

        await nc.close()

    @async_test
    async def test_number_of_consumer_replicas(self):
        nc = await nats.connect()

        js = nc.jetstream()
        await js.add_stream(name="TESTREPLICAS", subjects=["test.replicas"])
        for i in range(0, 10):
            await js.publish("test.replicas", f"{i}".encode())

        # Create consumer
        config = nats.js.api.ConsumerConfig(num_replicas=1, durable_name="mycons")
        cons = await js.add_consumer(stream="TESTREPLICAS", config=config)
        if cons.config.num_replicas:
            assert cons.config.num_replicas == 1

        await nc.close()

    @async_test
    async def test_consumer_with_name(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        tsub = await nc.subscribe("$JS.API.CONSUMER.>")

        # Create stream.
        await jsm.add_stream(name="ctests", subjects=["a", "b", "c.>"])
        await js.publish("a", b"hello world!")
        await js.publish("b", b"hello world!!")
        await js.publish("c.d", b"hello world!!!")
        await js.publish("c.d.e", b"hello world!!!!")

        # Create ephemeral pull consumer with a name.
        stream_name = "ctests"
        consumer_name = "ephemeral"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            ack_policy="explicit",
        )
        assert cinfo.config.name == consumer_name

        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.CREATE.ctests.ephemeral"

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"hello world!"
        ok = await msgs[0].ack_sync()
        assert ok

        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.MSG.NEXT.ctests.ephemeral"

        # Create durable pull consumer with a name.
        consumer_name = "durable"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            durable_name=consumer_name,
            ack_policy="explicit",
        )
        assert cinfo.config.name == consumer_name
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.CREATE.ctests.durable"

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"hello world!"
        ok = await msgs[0].ack_sync()
        assert ok
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.MSG.NEXT.ctests.durable"

        # Create durable pull consumer with a name and a filter_subject
        consumer_name = "durable2"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            durable_name=consumer_name,
            filter_subject="b",
            ack_policy="explicit",
        )
        assert cinfo.config.name == consumer_name
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.CREATE.ctests.durable2.b"

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"hello world!!"
        ok = await msgs[0].ack_sync()
        assert ok
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.MSG.NEXT.ctests.durable2"

        # Create durable pull consumer with a name and a filter_subject
        consumer_name = "durable3"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            durable_name=consumer_name,
            filter_subject=">",
            ack_policy="explicit",
        )
        assert cinfo.config.name == consumer_name
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.CREATE.ctests.durable3"

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"hello world!"
        ok = await msgs[0].ack_sync()
        assert ok
        msg = await tsub.next_msg()
        assert msg.subject == "$JS.API.CONSUMER.MSG.NEXT.ctests.durable3"

        # name and durable must match if both present.
        with pytest.raises(BadRequestError) as err:
            await jsm.add_consumer(
                stream_name,
                name="name1",
                durable_name="name2",
                ack_policy="explicit",
            )
        assert err.value.err_code == 10017
        assert err.value.description == "consumer name in subject does not match durable name in request"

        # Create ephemeral pull consumer with a name and inactive threshold.
        stream_name = "ctests"
        consumer_name = "inactive"
        cinfo = await jsm.add_consumer(
            stream_name,
            name=consumer_name,
            ack_policy="explicit",
            inactive_threshold=2,  # seconds
        )
        assert cinfo.config.name == consumer_name

        sub = await js.pull_subscribe_bind(consumer_name, stream_name)
        msgs = await sub.fetch(1)
        assert msgs[0].data == b"hello world!"
        ok = await msgs[0].ack_sync()
        assert ok

        cinfo = await sub.consumer_info()
        assert cinfo.config.inactive_threshold == 2.0

        await nc.close()

    @async_test
    async def test_jsm_stream_info_options(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()
        jsm = nc.jsm()

        # Create stream
        stream = await jsm.add_stream(name="foo", subjects=["foo.>"])

        for i in range(0, 5):
            await js.publish("foo.%d" % i, b"A")

        si = await jsm.stream_info("foo", subjects_filter=">")
        assert si.state.messages == 5
        assert si.state.subjects == {
            "foo.0": 1,
            "foo.1": 1,
            "foo.2": 1,
            "foo.3": 1,
            "foo.4": 1,
        }

        # When nothing matches streams subject will be empty.
        si = await jsm.stream_info("foo", subjects_filter="asdf")
        assert si.state.messages == 5
        assert si.state.subjects == None

        # By default do not report the number of subjects either.
        si = await jsm.stream_info("foo")
        assert si.state.messages == 5
        assert si.state.subjects == None


class ConsumerPauseResumeTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_consumer_pause_and_resume(self):
        """Test pausing and resuming a consumer"""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer pause/resume requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        jsm = nc.jsm()

        # Create a stream
        await jsm.add_stream(name="PAUSETEST", subjects=["pause.test"])

        # Publish some messages
        for i in range(5):
            await js.publish("pause.test", f"msg-{i}".encode())

        # Create a pull consumer
        consumer_name = "pause-consumer"
        await jsm.add_consumer(
            "PAUSETEST",
            name=consumer_name,
            durable_name=consumer_name,
            ack_policy="explicit",
        )

        # Get initial consumer info - may or may not be paused initially
        # (we'll test pausing anyway)
        initial_cinfo = await jsm.consumer_info("PAUSETEST", consumer_name)

        # Pause the consumer until a future time (1 hour from now)
        from datetime import datetime, timedelta, timezone

        pause_until = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

        pause_resp = await jsm.pause_consumer("PAUSETEST", consumer_name, pause_until)
        assert pause_resp.paused is True
        assert pause_resp.pause_remaining is not None

        # Verify consumer is still paused when we check info
        cinfo = await jsm.consumer_info("PAUSETEST", consumer_name)
        assert cinfo.paused is True

        # Resume the consumer
        resume_resp = await jsm.resume_consumer("PAUSETEST", consumer_name)
        assert resume_resp.paused is False

        # Verify consumer can now receive messages
        sub = await js.pull_subscribe_bind(consumer_name, "PAUSETEST")
        msgs = await sub.fetch(1, timeout=2)
        assert len(msgs) == 1
        # Message should be one of our published messages
        assert msgs[0].data in [b"msg-0", b"msg-1", b"msg-2", b"msg-3", b"msg-4"]
        await msgs[0].ack()

        await nc.close()

    @async_test
    async def test_consumer_pause_until_in_config(self):
        """Test creating a consumer with pause_until in config"""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer pause/resume requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        jsm = nc.jsm()

        # Create a stream
        await jsm.add_stream(name="PAUSECONFIG", subjects=["pause.config"])

        # Publish a message
        await js.publish("pause.config", b"test message")

        # Create a consumer with pause_until in the config
        from datetime import datetime, timedelta, timezone

        pause_until = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

        consumer_config = nats.js.api.ConsumerConfig(
            name="paused-consumer",
            durable_name="paused-consumer",
            ack_policy="explicit",
            pause_until=pause_until,
        )

        cinfo = await jsm.add_consumer("PAUSECONFIG", config=consumer_config)
        assert cinfo.paused is True
        # The server may round or adjust the pause_until time slightly
        assert cinfo.config.pause_until is not None

        await nc.close()

    @async_test
    async def test_consumer_pause_with_immediate_expiry(self):
        """Test pausing a consumer with an immediate expiry (effectively resume)"""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer pause/resume requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        jsm = nc.jsm()

        # Create a stream
        await jsm.add_stream(name="PAUSEIMMEDIATE", subjects=["pause.immediate"])

        # Create a consumer
        consumer_name = "immediate-consumer"
        await jsm.add_consumer(
            "PAUSEIMMEDIATE",
            name=consumer_name,
            durable_name=consumer_name,
            ack_policy="explicit",
        )

        # Pause with a time in the past (epoch) - should effectively resume
        resume_resp = await jsm.pause_consumer("PAUSEIMMEDIATE", consumer_name, "1970-01-01T00:00:00Z")
        assert resume_resp.paused is False

        await nc.close()


class ConsumerResetTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_reset_consumer(self):
        """Reset a consumer's delivery state (ADR-60)."""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 14:
            pytest.skip("consumer reset requires nats-server v2.14.0 or later")

        js = nc.jetstream()
        jsm = nc.jsm()

        await jsm.add_stream(name="RESETTEST", subjects=["reset.test"])

        # Publish a handful of messages.
        for i in range(5):
            await js.publish("reset.test", f"msg-{i}".encode())

        # Create a pull consumer and fetch (but do not ack) to inflate
        # num_ack_pending so reset has something to clear.
        consumer_name = "reset-consumer"
        await jsm.add_consumer(
            "RESETTEST",
            name=consumer_name,
            durable_name=consumer_name,
            ack_policy="explicit",
        )

        sub = await js.pull_subscribe_bind(consumer_name, "RESETTEST")
        msgs = await sub.fetch(3, timeout=2)
        assert len(msgs) == 3

        info = await jsm.consumer_info("RESETTEST", consumer_name)
        assert info.num_ack_pending == 3

        reset = await jsm.reset_consumer("RESETTEST", consumer_name)
        assert isinstance(reset, nats.js.api.ConsumerReset)
        assert reset.info.name == consumer_name
        assert reset.info.stream_name == "RESETTEST"
        # Delivery state is reset: pending and redelivered drop back to 0.
        assert reset.info.num_ack_pending == 0
        assert reset.info.num_redelivered == 0
        assert reset.info.delivered.consumer_seq == 0
        # reset_seq is one above the consumer's ack floor when no seq is given.
        assert reset.reset_seq == reset.info.ack_floor.stream_seq + 1

        await nc.close()

    @async_test
    async def test_reset_below_start_sequence_is_rejected(self):
        """A reset below opt_start_seq raises ConsumerInvalidResetError."""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 14:
            pytest.skip("consumer reset requires nats-server v2.14.0 or later")

        js = nc.jetstream()
        jsm = nc.jsm()
        await jsm.add_stream(name="RESETPIN", subjects=["reset.pin"])
        for i in range(5):
            await js.publish("reset.pin", f"msg-{i}".encode())

        await jsm.add_consumer(
            "RESETPIN",
            name="pinned",
            durable_name="pinned",
            ack_policy="explicit",
            deliver_policy="by_start_sequence",
            opt_start_seq=3,
        )

        with pytest.raises(ConsumerInvalidResetError):
            await jsm.reset_consumer("RESETPIN", "pinned", seq=1)

        await nc.close()


class ConsumerResetUnitTest(unittest.TestCase):
    """Pure unit tests for ConsumerReset parsing and error construction.

    Kept out of ConsumerResetTest because they exercise in-memory parsing
    with no I/O — the SingleJetStreamServerTestCase fixture would spin up
    a server per case for no reason.
    """

    def test_consumer_reset_parses_response(self):
        """ConsumerReset parses a server response dict."""
        resp = {
            "type": "io.nats.jetstream.api.v1.consumer_reset_response",
            "stream_name": "TEST",
            "name": "c1",
            "created": "2026-01-01T00:00:00Z",
            "config": {
                "name": "c1",
                "ack_policy": "explicit",
                "deliver_policy": "all",
            },
            "delivered": {"consumer_seq": 0, "stream_seq": 5},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 5},
            "num_ack_pending": 0,
            "num_redelivered": 0,
            "num_waiting": 0,
            "num_pending": 0,
            "reset_seq": 6,
        }

        reset = nats.js.api.ConsumerReset.from_response(resp)
        assert reset.reset_seq == 6
        assert reset.info.name == "c1"
        assert reset.info.stream_name == "TEST"
        assert reset.info.num_ack_pending == 0
        assert reset.info.delivered.stream_seq == 5
        assert reset.info.ack_floor.stream_seq == 5

    def test_consumer_reset_requires_reset_seq(self):
        """A response missing reset_seq fails loudly rather than defaulting to 0."""
        resp = {
            "type": "io.nats.jetstream.api.v1.consumer_reset_response",
            "stream_name": "TEST",
            "name": "c1",
            "created": "2026-01-01T00:00:00Z",
            "config": {"name": "c1", "ack_policy": "explicit", "deliver_policy": "all"},
            "delivered": {"consumer_seq": 0, "stream_seq": 5},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 5},
            "num_ack_pending": 0,
            "num_redelivered": 0,
            "num_waiting": 0,
            "num_pending": 0,
        }

        with self.assertRaises(KeyError):
            nats.js.api.ConsumerReset.from_response(resp)

    def test_consumer_invalid_reset_error_fields(self):
        """ConsumerInvalidResetError carries the API error fields."""
        exc = ConsumerInvalidResetError(
            code=400,
            description="consumer reset is invalid",
            err_code=10204,
        )

        assert exc.code == 400
        assert exc.err_code == 10204
        assert exc.description == "consumer reset is invalid"
        assert isinstance(exc, BadRequestError)
        assert isinstance(exc, APIError)


class SubscribeTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_queue_subscribe_deliver_group(self):
        nc = await nats.connect()
        js = nc.jetstream()

        await js.add_stream(name="qsub", subjects=["quux"])

        a, b, c = ([], [], [])

        async def cb1(msg):
            a.append(msg)

        async def cb2(msg):
            b.append(msg)

        async def cb3(msg):
            c.append(msg)

        subs = []

        # First queue subscriber will create.
        sub1 = await js.subscribe("quux", "wg", cb=cb1)

        # Rest of queue subscribers will bind to the same.
        sub2 = await js.subscribe("quux", "wg", cb=cb2)
        sub3 = await js.subscribe("quux", "wg", cb=cb3)

        # All should be bound to the same subject.
        assert sub1.subject == sub2.subject
        assert sub1.subject == sub3.subject

        subs.append(sub1)
        subs.append(sub2)
        subs.append(sub3)

        for i in range(100):
            await js.publish("quux", f"Hello World {i}".encode())

        delivered = [a, b, c]
        for _ in range(5):
            await asyncio.sleep(0.5)
            total = len(a) + len(b) + len(c)
            if total == 100:
                break

        # Check that there was a good balance among the group members.
        assert len(a) + len(b) + len(c) == 100
        for q in delivered:
            assert 10 <= len(q) <= 70

        # Now unsubscribe all.
        await sub1.unsubscribe()
        await sub2.drain()
        await sub3.unsubscribe()

        # Confirm that no more messages are received.
        for _ in range(200, 210):
            await js.publish("quux", f"Hello World {i}".encode())

        with pytest.raises(BadSubscriptionError):
            await sub1.unsubscribe()

        with pytest.raises(BadSubscriptionError):
            await sub2.drain()

        await nc.close()

    @async_test
    async def test_subscribe_push_bound(self):
        nc = await nats.connect()
        js = nc.jetstream()

        await js.add_stream(name="pbound", subjects=["pbound"])

        a, b = ([], [])

        async def cb1(msg):
            a.append(msg)

        async def cb2(msg):
            b.append(msg)

        for i in range(10):
            await js.publish("pbound", f"Hello World {i}".encode())

        # First subscriber will create.
        await js.subscribe("pbound", cb=cb1, durable="singleton")
        await asyncio.sleep(0.5)

        info = await js.consumer_info("pbound", "singleton")
        assert info.push_bound

        # Rest of subscribers will not bind because it is already bound.
        with pytest.raises(nats.js.errors.Error) as err:
            await js.subscribe("pbound", cb=cb2, durable="singleton")
        assert err.value.description == "consumer is already bound to a subscription"

        with pytest.raises(nats.js.errors.Error) as err:
            await js.subscribe("pbound", queue="foo", cb=cb2, durable="singleton")
        exp = "cannot create queue subscription 'foo' to consumer 'singleton'"
        assert err.value.description == exp

        # Wait the delivery of the messages.
        for i in range(5):
            if len(a) == 10:
                break
            await asyncio.sleep(0.2)
        assert len(a) == 10

        # Create a sync subscriber now.
        sub2 = await js.subscribe("pbound", durable="two")
        for i in range(10):
            msg = await sub2.next_msg()
            assert msg.data == f"Hello World {i}".encode()
            assert msg.metadata.sequence.stream == i + 1
            assert msg.metadata.sequence.consumer == i + 1

        await nc.close()

    @async_test
    async def test_ephemeral_subscribe(self):
        nc = await nats.connect()
        js = nc.jetstream()

        subject = "ephemeral"
        await js.add_stream(name=subject, subjects=[subject])

        for i in range(10):
            await js.publish(subject, f"Hello World {i}".encode())

        # First subscriber will create.
        sub1 = await js.subscribe(subject)
        sub2 = await js.subscribe(subject)

        recvd = 0
        async for msg in sub1.messages:
            recvd += 1
            await msg.ack_sync()

            if recvd == 10:
                break

        # Both should be able to process the messages at their own pace.
        assert sub1.pending_msgs == 0
        assert sub2.pending_msgs == 10

        info1 = await sub1.consumer_info()
        assert info1.stream_name == "ephemeral"
        assert info1.num_ack_pending == 0
        assert len(info1.name) > 0

        info2 = await sub2.consumer_info()
        assert info2.stream_name == "ephemeral"
        assert info2.num_ack_pending == 10
        assert len(info2.name) > 0
        assert info1.name != info2.name

    @async_test
    async def test_subscribe_bind(self):
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "hello-stream"
        subject_name = "hello-subject"
        consumer_name = "alice"
        await js.add_stream(name=stream_name, subjects=[subject_name])

        # Create the consumer and assign a deliver subject which
        # will then be picked up on bind.
        inbox = nc.new_inbox()
        config = nats.js.api.ConsumerConfig(deliver_subject=inbox)
        consumer_info = await js.add_consumer(
            stream=stream_name,
            config=config,
            durable_name=consumer_name,
        )
        assert consumer_info.stream_name == stream_name
        assert consumer_info.name == consumer_name
        assert consumer_info.config.durable_name == consumer_name

        # Subscribe using the deliver subject that was chosen before.
        sub = await js.subscribe_bind(
            stream=consumer_info.stream_name,
            consumer=consumer_info.name,
            config=consumer_info.config,
        )
        for i in range(10):
            await js.publish(subject_name, f"Hello World {i}".encode())

        msgs = []
        for i in range(0, 10):
            msg = await sub.next_msg()
            msgs.append(msg)
            await msg.ack()
            await asyncio.sleep(0.2)
        assert len(msgs) == 10
        assert sub.pending_msgs == 0

        info = await sub.consumer_info()
        assert info.num_ack_pending == 0
        assert info.num_pending == 0

    @async_test
    async def test_subscribe_custom_limits(self):
        errors = []

        async def error_cb(err):
            errors.append(err)

        nc = await nats.connect(error_cb=error_cb)
        js = nc.jetstream()

        await js.add_stream(name="cqsub", subjects=["quux"])

        a, b, c = ([], [], [])

        async def cb1(msg):
            a.append(msg)

        async def cb2(msg):
            b.append(msg)

        async def cb3(msg):
            c.append(msg)
            await asyncio.sleep(2)

        subs = []

        sub1 = await js.subscribe("quux", "wg", cb=cb1, pending_bytes_limit=15)
        assert sub1._pending_bytes_limit == 15
        assert sub1._pending_msgs_limit == 512 * 1024

        sub2 = await js.subscribe("quux", "wg", cb=cb2, pending_msgs_limit=-1)
        assert sub2._pending_bytes_limit == 256 * 1024 * 1024
        assert sub2._pending_msgs_limit == -1

        sub3 = await js.subscribe("quux", "wg", cb=cb3, pending_msgs_limit=5)
        assert sub3._pending_bytes_limit == 256 * 1024 * 1024
        assert sub3._pending_msgs_limit == 5

        # All should be bound to the same subject.
        assert sub1.subject == sub2.subject
        assert sub1.subject == sub3.subject

        subs.append(sub1)
        subs.append(sub2)
        subs.append(sub3)

        for i in range(100):
            await js.publish("quux", f"Hello World {i}".encode())

        # Only 3rd group should have ran into slow consumer errors.
        await asyncio.sleep(1)
        assert len(errors) > 0
        assert sub3.pending_msgs == 5
        for error in errors:
            assert error.sid == sub3._id

        await nc.close()

    @async_test
    async def test_unsubscribe_coroutines(self):
        nc = await nats.connect()
        js = nc.jetstream()

        await js.add_stream(name="qsub", subjects=["quux"])

        # Capture the number of active coroutines before subscription
        coroutines_before = len(asyncio.all_tasks())

        a = []

        async def cb(msg):
            a.append(msg)

        # Create a PushSubscription
        sub = await js.subscribe(
            "quux",
            cb=cb,
            ordered_consumer=True,
            config=nats.js.api.ConsumerConfig(idle_heartbeat=5),
        )

        # breakpoint()

        # Capture the number of active coroutines after subscription
        coroutines_after_subscribe = len(asyncio.all_tasks())

        # Unsubscribe from the subscription
        await sub.unsubscribe()

        # Wait a short time to allow for task cancellation
        await asyncio.sleep(0.1)

        # Capture the number of active coroutines after unsubscribing
        coroutines_after_unsubscribe = len(asyncio.all_tasks())

        # Close the connection
        await nc.close()

        # Assert that the number of active coroutines before and after unsubscribing is the same
        self.assertEqual(coroutines_before, coroutines_after_unsubscribe)
        self.assertNotEqual(coroutines_before, coroutines_after_subscribe)

    @async_test
    async def test_subscribe_push_config(self):
        nc = await nats.connect()
        js = nc.jetstream()

        await js.add_stream(name="pconfig", subjects=["pconfig"])

        s, d = ([], [])

        async def cb_s(msg):
            s.append(msg.data)

        async def cb_d(msg):
            d.append(msg.data)

        # Create config for our subscriber
        cc = nats.js.api.ConsumerConfig(name="pconfig-ps", deliver_subject="pconfig-deliver")

        # Make stream consumer with set deliver_subjct
        sub_s = await js.subscribe("pconfig", stream="pconfig", cb=cb_s, config=cc)
        # Make direct sub on deliver_subject
        sub_d = await nc.subscribe("pconfig-deliver", "check-queue", cb=cb_d)

        # Stream consumer sub should have configured subject
        assert sub_s.subject == "pconfig-deliver"

        # Publish some messages
        for i in range(10):
            await js.publish("pconfig", f"Hello World {i}".encode())

        await asyncio.sleep(0.5)
        # Both subs should receive same messages, but we are not sure about order
        assert len(s) == len(d)
        assert set(s) == set(d)

        # Cleanup
        await js.delete_consumer("pconfig", "pconfig-ps")
        await js.delete_stream("pconfig")
        await nc.close()

    @async_long_test
    async def test_subscribe_filter_subjects(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        await js.add_stream(name="events", subjects=["events.>"])
        a = []

        def cb(msg):
            a.append(msg)

        sub = await js.subscribe(
            "events.>",
            "filter",
            cb=cb,
            config=nats.js.api.ConsumerConfig(
                filter_subjects=["events.1", "events.2"],
            ),
        )
        for i in range(0, 15):
            await js.publish("events.%d" % i, b"i:%d" % i)
        await asyncio.sleep(1)
        assert len(a) == 2

        info = await sub.consumer_info()
        assert info.num_pending == 0

        await nc.close()


class AckPolicyTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_ack_v2_tokens(self):
        nc = await nats.connect()

        # At least 11 tokens case
        msg = Msg(nc)
        domain = "foo_domain"
        account_hash = "bar_account"
        stream_name = "stream"
        consumer_name = "consumer"
        num_delivered = 1
        stream_sequence = 2
        consumer_sequence = 2
        timestamp = 1662856107340506000
        num_pending = 20
        msg.reply = f"$JS.ACK.{domain}.{account_hash}.{stream_name}.{consumer_name}.{num_delivered}.{stream_sequence}.{consumer_sequence}.{timestamp}.{num_pending}"
        meta = msg.metadata
        assert meta.domain == domain
        assert meta.stream == stream_name
        assert meta.consumer == consumer_name
        assert meta.sequence.stream == stream_sequence
        assert meta.sequence.consumer == consumer_sequence
        assert meta.num_delivered == num_delivered
        assert meta.num_pending == num_pending
        exp = datetime.datetime(2022, 9, 11, 0, 28, 27, 340506, tzinfo=datetime.timezone.utc)
        assert meta.timestamp.astimezone(datetime.timezone.utc) == exp

        # Complete v2 tokens (last one discarded)
        msg = Msg(nc)
        msg.reply = f"$JS.ACK.{domain}.{account_hash}.{stream_name}.{consumer_name}.{num_delivered}.{stream_sequence}.{consumer_sequence}.{timestamp}.{num_pending}.123456"
        meta = msg.metadata
        assert meta.domain == domain
        assert meta.stream == stream_name
        assert meta.consumer == consumer_name
        assert meta.sequence.stream == stream_sequence
        assert meta.sequence.consumer == consumer_sequence
        assert meta.num_delivered == num_delivered
        assert meta.num_pending == num_pending
        assert meta.timestamp.astimezone(datetime.timezone.utc) == datetime.datetime(
            2022, 9, 11, 0, 28, 27, 340506, tzinfo=datetime.timezone.utc
        )

    @async_test
    async def test_double_acking_pull_subscribe(self):
        nc = await nats.connect()

        js = nc.jetstream()
        await js.add_stream(name="TESTACKS", subjects=["test"])
        for i in range(0, 10):
            await js.publish("test", f"{i}".encode())

        # Pull Subscriber
        psub = await js.pull_subscribe("test", "durable")
        msgs = await psub.fetch(1)

        info = await psub.consumer_info()
        assert info.num_pending == 9
        assert info.num_ack_pending == 1

        msg = msgs[0]
        await msg.ack()
        await asyncio.sleep(0.5)
        with pytest.raises(MsgAlreadyAckdError):
            await msg.ack()

        info = await psub.consumer_info()
        assert info.num_pending == 9
        assert info.num_ack_pending == 0

        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.nak()
        with pytest.raises(MsgAlreadyAckdError):
            await msg.ack()
        info = await psub.consumer_info()
        assert info.num_pending == 8
        assert info.num_ack_pending == 1

        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.in_progress()
        await asyncio.sleep(0.5)
        await msg.in_progress()
        await msg.ack()
        await asyncio.sleep(1)

        info = await psub.consumer_info()
        assert info.num_pending == 8
        assert info.num_ack_pending == 0

        await nc.close()

    @async_test
    async def test_double_acking_subscribe(self):
        errors = []

        async def error_handler(e):
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)

        js = nc.jetstream()
        await js.add_stream(name="TESTACKS", subjects=["test"])
        for i in range(0, 10):
            await js.publish("test", f"{i}".encode())

        async def ocb(msg):
            # Ack the first one only.
            if msg.metadata.sequence.stream == 1:
                await msg.ack()
                return

            await msg.nak()
            await msg.ack()

            # Backoff to avoid a lot of redeliveries from nak protocol,
            # could get thousands per sec otherwise.
            if msg.metadata.sequence.stream == 10:
                await asyncio.sleep(1)

        # Subscriber
        sub = await js.subscribe("test", cb=ocb)
        await asyncio.sleep(0.5)
        info = await sub.consumer_info()
        assert info.num_ack_pending == 9
        assert info.num_pending == 0
        await sub.unsubscribe()

        assert len(errors) > 0
        assert isinstance(errors[0], MsgAlreadyAckdError)

        await nc.close()

    @async_test
    async def test_nak_delay(self):
        nc = await nats.connect()
        stream = uuid.uuid4().hex
        subject = uuid.uuid4().hex

        js = nc.jetstream()
        await js.add_stream(name=stream, subjects=[subject])
        await js.publish(subject, b"message")

        psub = await js.pull_subscribe(subject, "durable")
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.nak()

        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.nak(2)

        received = False

        async def f():
            nonlocal received
            await psub.fetch(1, None)
            received = True

        task = asyncio.create_task(f())
        assert received is False
        await asyncio.sleep(1)
        assert received is False
        await asyncio.sleep(0.5)
        assert received is False
        await asyncio.sleep(0.6)
        assert task.done()
        assert received


class AckNonJSMessageTest(unittest.IsolatedAsyncioTestCase):
    # Subject without domain: $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm>.<pending>
    V1_REPLY = "$JS.ACK.stream.consumer.1.2.2.1662856107340506000.20"
    # Subject with domain: $JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.
    #   <sseq>.<cseq>.<tm>.<pending>.<a token with a random value>
    V2_REPLY = "$JS.ACK.foo_domain.bar_account.stream.consumer.1.2.2.1662856107340506000.20.123456"

    ACK_METHODS = ("ack", "ack_sync", "nak", "in_progress", "term")

    @staticmethod
    def _mock_client():
        nc = mock.Mock()
        nc.publish = mock.AsyncMock()
        nc.request = mock.AsyncMock()
        return nc

    async def test_ack_methods_raise_when_reply_is_not_a_js_ack_subject(self):
        replies = (
            None,
            "",
            "_INBOX.7YqKp3Lm",
            "reply.to.me",
            "$JS.ACK.too.few.tokens",
            "$JS.API.CONSUMER.MSG.NEXT.stream.consumer.1",
            "$JS.FC.stream.consumer.1",
        )
        for reply in replies:
            for name in self.ACK_METHODS:
                with self.subTest(reply=reply, method=name):
                    nc = self._mock_client()
                    msg = Msg(nc, reply=reply)
                    with self.assertRaises(NotJSMessageError):
                        await getattr(msg, name)()
                    nc.publish.assert_not_awaited()
                    nc.request.assert_not_awaited()
                    self.assertFalse(msg.is_acked)

    async def test_ack_methods_still_work_on_js_ack_subject(self):
        for reply in (self.V1_REPLY, self.V2_REPLY):
            expected = {
                "ack": ("publish", (reply,), {}),
                "ack_sync": ("request", (reply,), {"timeout": 1.0}),
                "nak": ("publish", (reply, b"-NAK"), {}),
                "in_progress": ("publish", (reply, b"+WPI"), {}),
                "term": ("publish", (reply, b"+TERM"), {}),
            }
            for name, (api, args, kwargs) in expected.items():
                with self.subTest(reply=reply, method=name):
                    nc = self._mock_client()
                    msg = Msg(nc, reply=reply)
                    await getattr(msg, name)()
                    getattr(nc, api).assert_awaited_once_with(*args, **kwargs)
                    self.assertEqual(msg.is_acked, name != "in_progress")


class AckNonJSMessageServerTest(SingleServerTestCase):
    @async_test
    async def test_ack_methods_on_core_request_reply_message(self):
        nc = await nats.connect()
        errors = []
        done = asyncio.Event()

        async def responder(msg):
            assert msg.reply.startswith("_INBOX.")
            for ack in (msg.ack, msg.ack_sync, msg.nak, msg.in_progress, msg.term):
                try:
                    await ack()
                except NotJSMessageError as e:
                    errors.append(e)
            self.assertFalse(msg.is_acked)
            done.set()

        await nc.subscribe("service", cb=responder)
        await nc.flush()

        # Nothing is published to the requester's inbox, so the request can only time out.
        with self.assertRaises(nats.errors.TimeoutError):
            await nc.request("service", b"ping", timeout=1)
        await asyncio.wait_for(done.wait(), timeout=1)

        self.assertEqual(len(errors), 5)

        await nc.close()


class AckV2Test(SingleJetStreamServerAckV2TestCase):
    @async_test
    async def test_ordered_consumer(self):
        nc = await nats.connect()
        js = nc.jetstream()
        await js.add_stream(name="ACKV2", subjects=["ackv2"])
        for i in range(3):
            await js.publish("ackv2", f"msg-{i}".encode())

        sub = await js.subscribe("ackv2", ordered_consumer=True, idle_heartbeat=0.3)
        for i in range(3):
            msg = await sub.next_msg()
            assert msg.data == f"msg-{i}".encode()
            assert msg.metadata.sequence.consumer == i + 1

        # Idle heartbeats are checked against the last delivered sequences.
        await asyncio.sleep(1)
        info = await sub.consumer_info()
        assert info.delivered.consumer_seq == 3

        await nc.close()

    @async_test
    async def test_object_store_get(self):
        nc = await nats.connect()
        js = nc.jetstream()
        obs = await js.create_object_store(bucket="ACKV2")

        meta = nats.js.api.ObjectMeta(options=nats.js.api.ObjectMetaOptions(max_chunk_size=5))
        await obs.put("foo", b"filevalue", meta=meta)
        result = await obs.get("foo")
        assert result.data == b"filevalue"

        await nc.close()


class DiscardPolicyTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_with_discard_new_and_discard_new_per_subject_set(self):
        # Connect to NATS and create JetStream context
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "FOO0"
        config = nats.js.api.StreamConfig(
            name=stream_name,
            discard=nats.js.api.DiscardPolicy.NEW,
            discard_new_per_subject=True,
            max_msgs_per_subject=100,
        )

        await js.add_stream(config)
        info = await js.stream_info(stream_name)
        self.assertEqual(info.config.discard, nats.js.api.DiscardPolicy.NEW)
        self.assertEqual(info.config.discard_new_per_subject, True)

        # Close the NATS connection after the test
        await nc.close()

    @async_test
    async def test_with_discard_new_and_discard_new_per_subject_not_set(self):
        # Connect to NATS and create JetStream context
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "FOO1"
        config = nats.js.api.StreamConfig(
            name=stream_name,
            discard=nats.js.api.DiscardPolicy.NEW,
            discard_new_per_subject=False,
            max_msgs_per_subject=100,
        )

        await js.add_stream(config)
        info = await js.stream_info(stream_name)
        self.assertEqual(info.config.discard, nats.js.api.DiscardPolicy.NEW)
        self.assertEqual(info.config.discard_new_per_subject, False)

        await nc.close()

    @async_test
    async def test_with_discard_old_and_discard_new_per_subject_set(self):
        # Connect to NATS and create JetStream context
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "FOO2"
        config = nats.js.api.StreamConfig(
            name=stream_name,
            discard="DiscardOld",
            discard_new_per_subject=True,
            max_msgs_per_subject=100,
        )

        with self.assertRaises(APIError):
            await js.add_stream(config)

        # Close the NATS connection after the test
        await nc.close()

    @async_test
    async def test_with_discard_old_and_discard_new_per_subject_not_set(self):
        # Connect to NATS and create JetStream context
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "FOO3"
        config = nats.js.api.StreamConfig(
            name=stream_name,
            discard="DiscardOld",
            discard_new_per_subject=True,
            max_msgs_per_subject=100,
        )

        with self.assertRaises(APIError):
            await js.add_stream(config)

        await nc.close()

    @async_test
    async def test_with_discard_new_and_discard_new_per_subject_set_no_max_msgs(self):
        # Connect to NATS and create JetStream context
        nc = await nats.connect()
        js = nc.jetstream()

        stream_name = "FOO4"
        config = nats.js.api.StreamConfig(
            name=stream_name,
            discard=nats.js.api.DiscardPolicy.NEW,
            discard_new_per_subject=True,
        )

        with self.assertRaises(APIError):
            await js.add_stream(config)

        await nc.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [None, "ORDERS"])
@pytest.mark.parametrize(
    "durable, queue, config_fields, error",
    [
        ("reader", None, {}, "durable"),
        (None, None, {"durable_name": "reader"}, "durable"),
        (None, "workers", {}, "queue"),
        (None, None, {"deliver_group": "workers"}, "queue"),
    ],
)
async def test_ordered_subscribe_rejects_durable_and_queue_before_side_effects(
    stream, durable, queue, config_fields, error
):
    nc = NATS()
    js = nc.jetstream()
    config = nats.js.api.ConsumerConfig(**config_fields)
    original_config = vars(config).copy()
    nc.request = mock.AsyncMock(side_effect=AssertionError("unexpected API request"))
    nc.new_inbox = mock.Mock(side_effect=AssertionError("unexpected inbox allocation"))
    nc.subscribe = mock.AsyncMock(side_effect=AssertionError("unexpected subscription"))

    with pytest.raises(nats.js.errors.Error, match=f"{error}.*ordered consumer"):
        await js.subscribe("orders", stream=stream, durable=durable, queue=queue, config=config, ordered_consumer=True)

    nc.request.assert_not_awaited()
    nc.new_inbox.assert_not_called()
    nc.subscribe.assert_not_awaited()
    assert vars(config) == original_config


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "config_fields, error", [({"durable_name": "reader"}, "durable"), ({"deliver_group": "workers"}, "queue")]
)
async def test_ordered_subscribe_bind_rejects_durable_and_queue_before_side_effects(config_fields, error):
    nc = NATS()
    js = nc.jetstream()
    config = nats.js.api.ConsumerConfig(deliver_subject="_INBOX.orders", **config_fields)
    original_config = vars(config).copy()
    nc.subscribe = mock.AsyncMock(side_effect=AssertionError("unexpected subscription"))

    with pytest.raises(nats.js.errors.Error, match=f"{error}.*ordered consumer"):
        await js.subscribe_bind(stream="ORDERS", config=config, consumer="reader", ordered_consumer=True)

    nc.subscribe.assert_not_awaited()
    assert vars(config) == original_config


@pytest.mark.parametrize(
    "policy,start_seq,start_time",
    [
        (nats.js.api.DeliverPolicy.ALL, None, None),
        (nats.js.api.DeliverPolicy.LAST, None, None),
        (nats.js.api.DeliverPolicy.NEW, None, None),
        (nats.js.api.DeliverPolicy.LAST_PER_SUBJECT, None, None),
        (nats.js.api.DeliverPolicy.BY_START_SEQUENCE, 42, None),
        (nats.js.api.DeliverPolicy.BY_START_TIME, None, datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)),
    ],
)
async def test_ordered_consumer_reset_preserves_initial_policy(policy, start_seq, start_time):
    nc = NATS()
    js = nc.jetstream()
    sub = mock.Mock(_id=1)
    psub = mock.Mock(_id=1)
    config = nats.js.api.ConsumerConfig(
        deliver_subject="original",
        deliver_policy=policy,
        opt_start_seq=start_seq,
        opt_start_time=start_time,
    )
    jsi = js._JSI(js, nc, "TEST", True, psub, sub, config)
    nc._subs[1] = sub
    nc._sid = 1
    recreated = asyncio.Event()

    async def recreate():
        recreated.set()

    with mock.patch.multiple(nc, _send_unsubscribe=mock.AsyncMock(), _send_subscribe=mock.AsyncMock()):
        with mock.patch.object(jsi, "recreate_consumer", new=recreate):
            # Repeated resets before the first accepted message must not lose the policy.
            for _ in range(2):
                recreated.clear()
                assert await jsi.reset_ordered_consumer(1)
                await asyncio.wait_for(recreated.wait(), timeout=1)
                assert config.deliver_subject != "original"
                assert config.deliver_policy == policy
                assert config.opt_start_seq == start_seq
                assert config.opt_start_time == start_time

            jsi._sseq = 50
            recreated.clear()
            assert await jsi.reset_ordered_consumer(51)
            await asyncio.wait_for(recreated.wait(), timeout=1)
            assert config.deliver_policy == nats.js.api.DeliverPolicy.BY_START_SEQUENCE
            assert config.opt_start_seq == 51
            assert config.opt_start_time is None


class OrderedConsumerTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_ordered_consumer_initial_policy_after_first_message_loss(self):
        errors = []

        async def error_handler(error):
            errors.append(error)

        nc = await nats.connect(error_cb=error_handler)
        try:
            js = nc.jetstream()
            await js.add_stream(name="INITIAL_POLICY", subjects=["initial.*"], storage="memory")
            for i in range(5):
                await js.publish("initial.a", f"a-{i}".encode())
                await js.publish("initial.b", f"b-{i}".encode())

            original_build_message = nc._build_message
            dropped = []

            def drop_first_message(sid, subject, reply, data, headers):
                if subject.startswith(b"initial.") and not dropped:
                    dropped.append(data)
                    return None
                return original_build_message(sid, subject, reply, data, headers)

            with mock.patch.object(nc, "_build_message", new=drop_first_message):
                sub = await js.subscribe(
                    "initial.*",
                    ordered_consumer=True,
                    deliver_policy=nats.js.api.DeliverPolicy.LAST_PER_SUBJECT,
                    idle_heartbeat=0.3,
                )
                for expected in (b"a-4", b"b-4"):
                    msg = await sub.next_msg(timeout=1)
                    assert msg.data == expected

                assert dropped == [b"a-4"]
                with pytest.raises(nats.errors.TimeoutError):
                    await sub.next_msg(timeout=0.1)

                await js.publish("initial.a", b"new")
                assert (await sub.next_msg(timeout=1)).data == b"new"
                assert errors == []
        finally:
            await nc.close()

    @async_test
    async def test_ordered_consumer_reset_preserves_next_sequence(self):
        errors = []

        async def error_handler(error):
            errors.append(error)

        nc = await nats.connect(error_cb=error_handler)
        try:
            js = nc.jetstream()
            await js.add_stream(name="ORDERED_RESET", subjects=["ordered.reset"], storage="memory")
            sub = await js.subscribe("ordered.reset", ordered_consumer=True)
            original_name = (await sub.consumer_info()).name

            await js.publish("ordered.reset", b"first")
            first = await sub.next_msg(timeout=1)
            assert first.data == b"first"
            assert first.metadata.sequence.stream == 1

            await sub._sub._jsi.reset_ordered_consumer(2)
            await js.publish("ordered.reset", b"second")
            second = await sub.next_msg(timeout=1)
            assert second.data == b"second"
            assert second.metadata.sequence.stream == 2

            async def wait_for_consumer_name():
                # Delivery can precede the API response that records the new name.
                while sub._consumer == original_name:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(wait_for_consumer_name(), timeout=1)
            info = await sub.consumer_info()
            assert info.name != original_name
            assert info.config.durable_name is None
            assert info.config.deliver_group is None
            assert errors == []
        finally:
            await nc.close()

    @async_test
    async def test_flow_control(self):
        errors = []

        async def error_handler(e):
            print("Error:", e)
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)

        js = nc.jetstream()

        subject = "flow"
        await js.add_stream(name=subject, subjects=[subject])

        async def cb(msg):
            await msg.ack()

        with pytest.raises(nats.js.errors.APIError) as err:
            sub = await js.subscribe(subject, cb=cb, flow_control=True)
        assert err.value.description == "consumer with flow control also needs heartbeats"

        sub = await js.subscribe(subject, cb=cb, flow_control=True, idle_heartbeat=0.5)

        tasks = []

        async def producer():
            mlen = 128 * 1024
            msg = b"A" * mlen

            # Send it in chunks
            i = 0
            chunksize = 256
            while i < mlen:
                chunk = None
                if mlen - i <= chunksize:
                    chunk = msg[i:]
                else:
                    chunk = msg[i : i + chunksize]
                i += chunksize
                task = asyncio.create_task(js.publish(subject, chunk))
                tasks.append(task)

        task = asyncio.create_task(producer())
        await asyncio.wait_for(task, timeout=1)
        await asyncio.gather(*tasks)

        for _ in range(0, 5):
            await sub.consumer_info()
            await asyncio.sleep(0.5)

        await nc.close()

    @async_test
    async def test_ordered_consumer(self):
        errors = []

        async def error_handler(e):
            print("Error:", e)
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        subject = "osub"
        await js.add_stream(name=subject, subjects=[subject], storage="memory")

        msgs = []

        async def cb(msg):
            msgs.append(msg)
            await msg.ack()

        sub = await js.subscribe(
            subject,
            cb=cb,
            ordered_consumer=True,
            idle_heartbeat=0.3,
        )

        tasks = []
        expected_size = 1048576

        async def producer():
            mlen = 1024 * 1024
            msg = b"A" * mlen

            # Send it in chunks
            i = 0
            chunksize = 1024
            while i < mlen:
                chunk = None
                if mlen - i <= chunksize:
                    chunk = msg[i:]
                else:
                    chunk = msg[i : i + chunksize]
                i += chunksize
                task = asyncio.create_task(js.publish(subject, chunk, headers={"data": "true"}))
                await asyncio.sleep(0)
                tasks.append(task)

        task = asyncio.create_task(producer())
        await asyncio.wait_for(task, timeout=4)
        await asyncio.gather(*tasks)
        assert len(msgs) == 1024

        received_payload = bytearray(b"")
        for msg in msgs:
            received_payload.extend(msg.data)
        assert len(received_payload) == expected_size

        for _ in range(0, 5):
            info = await sub.consumer_info()
            if info.num_pending == 0:
                break
            await asyncio.sleep(0.5)

        info = await sub.consumer_info()
        assert info.num_pending == 0
        await nc.close()

    @async_long_test
    async def test_ordered_consumer_single_loss(self):
        errors = []

        async def error_handler(e):
            print("Error:", e)
            errors.append(e)

        # Consumer
        nc = await nats.connect(error_cb=error_handler)

        # Producer
        nc2 = await nats.connect(error_cb=error_handler)

        js = nc.jetstream()
        js2 = nc2.jetstream()

        # Consumer will lose some messages.
        orig_build_message = nc._build_message

        def _build_message(sid, subject, reply, data, headers):
            r = random.randint(0, 100)
            if r <= 10 and headers and headers.get("data"):
                nc._build_message = orig_build_message
                return

            return nc.msg_class(
                subject=subject.decode(),
                reply=reply.decode(),
                data=data,
                headers=headers,
                _client=nc,
                _sid=sid,
            )

        # Override to introduce arbitrary loss.
        nc._build_message = _build_message

        subject = "osub2"
        await js2.add_stream(name=subject, subjects=[subject], storage="memory")

        # Consumer callback.
        future = asyncio.Future()
        msgs = []

        async def cb(msg):
            msgs.append(msg)
            if len(msgs) >= 1024:
                if not future.done():
                    future.set_result(True)
            await msg.ack()

        sub = await js.subscribe(
            subject,
            cb=cb,
            ordered_consumer=True,
            idle_heartbeat=0.3,
        )

        tasks = []
        expected_size = 1048576

        async def producer():
            mlen = 1024 * 1024
            msg = b"A" * mlen

            # Send it in chunks
            i = 0
            chunksize = 1024
            while i < mlen:
                chunk = None
                if mlen - i <= chunksize:
                    chunk = msg[i:]
                else:
                    chunk = msg[i : i + chunksize]
                i += chunksize
                task = asyncio.create_task(nc2.publish(subject, chunk, headers={"data": "true"}))
                tasks.append(task)

        task = asyncio.create_task(producer())
        await asyncio.wait_for(task, timeout=2)
        await asyncio.gather(*tasks)

        # Async publishing complete
        await nc2.flush()
        await asyncio.sleep(1)

        # Wait until callback receives all the messages.
        await asyncio.wait_for(future, timeout=5)
        assert len(msgs) == 1024

        received_payload = bytearray(b"")
        for msg in msgs:
            received_payload.extend(msg.data)
        assert len(received_payload) == expected_size

        for _ in range(0, 5):
            info = await sub.consumer_info()
            if info.num_pending == 0:
                break
            await asyncio.sleep(1)

        info = await sub.consumer_info()
        assert info.num_pending == 0
        await nc.close()
        await nc2.close()

    @async_long_test
    async def test_ordered_consumer_larger_streams(self):
        errors = []
        reconnected = asyncio.Event()

        async def consumer_reconnected_cb():
            reconnected.set()

        async def error_handler(e):
            errors.append(e)

        # Consumer
        nc = await nats.connect(error_cb=error_handler, reconnected_cb=consumer_reconnected_cb)

        # Producer
        nc2 = await nats.connect(error_cb=error_handler)

        js = nc.jetstream()
        js2 = nc2.jetstream()

        subject = "ORDERS"
        await js2.add_stream(name=subject, subjects=[subject], storage="file")

        tasks = []

        async def producer():
            mlen = 10 * 1024 * 1024
            msg = b"A" * mlen

            # Send it in chunks
            i = 0
            chunksize = 1024
            while i < mlen:
                chunk = None
                if mlen - i <= chunksize:
                    chunk = msg[i:]
                else:
                    chunk = msg[i : i + chunksize]
                i += chunksize
                task = asyncio.create_task(nc2.publish(subject, chunk, headers={"data": "true"}))
                tasks.append(task)

        task = asyncio.create_task(producer())
        await asyncio.wait_for(task, timeout=5)
        await asyncio.gather(*tasks)

        stream = await js.stream_info(subject)

        # Try with callback which should be fastest.
        i = 0
        done = asyncio.Future()

        async def cb(msg):
            nonlocal i
            nonlocal done
            data = msg.data.decode("utf-8")
            i += 1
            if i == stream.state.messages:
                if not done.done():
                    done.set_result(True)

        sub = await js.subscribe(subject, cb=cb, ordered_consumer=True, idle_heartbeat=0.5)
        await asyncio.wait_for(done, 10)

        # Using only next_msg which would be slower.
        sub = await js.subscribe(subject, ordered_consumer=True, idle_heartbeat=0.5)
        i = 0
        while i < stream.state.messages:
            try:
                msg = await sub.next_msg()
                data = msg.data.decode("utf-8")
                if i % 1000 == 0:
                    await asyncio.sleep(0)
                i += 1
            except TimeoutError:
                continue

        ######################
        # Reconnecting       #
        ######################
        sub = await js.subscribe(subject, ordered_consumer=True, idle_heartbeat=0.5)
        i = 0
        restarted = False
        while i < stream.state.messages:
            # `i` only advances on a successful read, so guard on a flag rather
            # than on `i` itself: a next_msg timeout would otherwise re-enter
            # this block and restart the server again on every retry.
            if i >= 5000 and not restarted:
                restarted = True
                reconnected.clear()
                await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
                await asyncio.sleep(0.2)
                await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].start)
                await asyncio.wait_for(reconnected.wait(), 5)
            try:
                msg = await sub.next_msg()
                data = msg.data.decode("utf-8")
                if i % 1000 == 0:
                    await asyncio.sleep(0)
                i += 1
            except TimeoutError:
                continue

        i = 0
        done = asyncio.Future()
        restarted = False

        async def cb(msg):
            nonlocal i
            nonlocal done
            nonlocal restarted

            if i >= 10000 and not restarted:
                restarted = True
                reconnected.clear()
                await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
                await asyncio.sleep(0.2)
                await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].start)
                try:
                    await asyncio.wait_for(reconnected.wait(), 5)
                except asyncio.TimeoutError as err:
                    # Errors raised here are handed to error_cb and would
                    # otherwise surface only as an opaque `done` timeout.
                    if not done.done():
                        done.set_exception(err)
                    return

            data = msg.data.decode("utf-8")
            i += 1
            if i == stream.state.messages:
                if not done.done():
                    done.set_result(True)

        sub = await js.subscribe(subject, cb=cb, ordered_consumer=True, idle_heartbeat=0.5)
        await asyncio.wait_for(done, 10)

        await nc.close()
        await nc2.close()

    @async_test
    async def test_recreate_consumer_on_failed_hbs(self):
        errors = []

        async def error_handler(e):
            print(e)
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()
        await js.add_stream(name="MY_STREAM", subjects=["test.*"], storage="memory")
        subject = "test.1"
        for m in ["1", "2", "3"]:
            await js.publish(subject=subject, payload=m.encode())

        sub = await js.subscribe(subject, ordered_consumer=True, idle_heartbeat=0.5)
        info = await sub.consumer_info()
        orig_name = info.name
        await js.delete_consumer("MY_STREAM", info.name)
        await asyncio.sleep(3)  # now the consumer should reset due to missing HB

        info = await sub.consumer_info()
        self.assertTrue(orig_name != info.name)
        await js.delete_stream("MY_STREAM")

    @async_test
    async def test_ordered_consumer_by_start_time_resumes_after_reset(self):
        errors = []

        async def error_handler(e):
            print("Error:", e)
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()
        subject = "osub-start-time"
        await js.add_stream(name=subject, subjects=[subject], storage="memory")
        for i in range(1, 4):
            await js.publish(subject, f"msg-{i}".encode())

        sub = await js.subscribe(
            subject,
            ordered_consumer=True,
            idle_heartbeat=0.3,
            config=nats.js.api.ConsumerConfig(
                deliver_policy=nats.js.api.DeliverPolicy.BY_START_TIME,
                opt_start_time=datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1),
            ),
        )
        for i in range(1, 4):
            msg = await sub.next_msg(timeout=1)
            assert msg.data == f"msg-{i}".encode()

        # Without heartbeats the client resets the ordered consumer and
        # re-creates it from the next stream sequence.
        info = await sub.consumer_info()
        await js.delete_consumer(subject, info.name)
        for i in range(4, 6):
            await js.publish(subject, f"msg-{i}".encode())

        msg = await sub.next_msg(timeout=3)
        assert msg.data == b"msg-4"
        msg = await sub.next_msg(timeout=1)
        assert msg.data == b"msg-5"
        # A rejected re-create reaches error_cb as an APIError. Other errors are
        # ignored, since the first connect can be refused while nats-server starts.
        api_errors = [e for e in errors if isinstance(e, nats.js.errors.APIError)]
        assert api_errors == []
        await nc.close()


class OrderedConsumerResetUnitTest(unittest.IsolatedAsyncioTestCase):
    async def test_reset_by_start_sequence_clears_start_time(self):
        nc = NATS()
        js = nc.jetstream()
        config = nats.js.api.ConsumerConfig(
            deliver_subject="_INBOX.original",
            deliver_policy=nats.js.api.DeliverPolicy.BY_START_TIME,
            opt_start_time=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
        )
        jsi = js._JSI(js, nc, "TEST", True, mock.Mock(_id=1), mock.Mock(_id=1), config)
        jsi._sseq = 5

        with mock.patch.multiple(nc, _send_unsubscribe=mock.AsyncMock(), _send_subscribe=mock.AsyncMock()):
            with mock.patch.object(jsi, "recreate_consumer", new_callable=mock.AsyncMock):
                assert await jsi.reset_ordered_consumer(jsi._sseq + 1)

        # The server rejects a start time together with BY_START_SEQUENCE.
        assert jsi._ccreq.deliver_policy == nats.js.api.DeliverPolicy.BY_START_SEQUENCE
        assert jsi._ccreq.opt_start_seq == 6
        assert jsi._ccreq.opt_start_time is None
        assert "opt_start_time" not in jsi._ccreq.as_dict()


class KVTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_kv_metadata(self):
        nc = await nats.connect()
        try:
            js = nc.jetstream()
            metadata = {"owner": "example", "environment": "test"}
            cases = [
                (
                    "CONFIG_METADATA",
                    {"config": nats.js.api.KeyValueConfig(bucket="CONFIG_METADATA", metadata=metadata)},
                ),
                ("KEYWORD_METADATA", {"bucket": "KEYWORD_METADATA", "metadata": metadata}),
                (
                    "OVERRIDE_METADATA",
                    {
                        "config": nats.js.api.KeyValueConfig(
                            bucket="OVERRIDE_METADATA", metadata={"owner": "original"}
                        ),
                        "metadata": metadata,
                    },
                ),
            ]
            for bucket, params in cases:
                with self.subTest(bucket=bucket):
                    kv = await js.create_key_value(**params)
                    info = await js.stream_info(f"KV_{bucket}")
                    assert info.config.metadata.items() >= metadata.items()
                    status = await kv.status()
                    assert status.stream_info.config.metadata.items() >= metadata.items()
                    await kv.put("key", b"value")
                    assert (await kv.get("key")).value == b"value"
        finally:
            await nc.close()

    @async_test
    async def test_kv_metadata_unset_or_empty(self):
        nc = await nats.connect()
        try:
            js = nc.jetstream()
            for bucket, params in [("NO_METADATA", {}), ("EMPTY_METADATA", {"metadata": {}})]:
                with self.subTest(bucket=bucket):
                    kv = await js.create_key_value(bucket=bucket, **params)
                    info = await js.stream_info(f"KV_{bucket}")
                    assert not info.config.metadata or all(key.startswith("_nats.") for key in info.config.metadata)
                    await kv.put("key", b"value")
                    assert (await kv.get("key")).value == b"value"
        finally:
            await nc.close()

    @async_test
    async def test_kv_metadata_invalid_format(self):
        nc = await nats.connect()
        try:
            with pytest.raises(ValueError, match="nats: invalid metadata format"):
                await nc.jetstream().create_key_value(bucket="INVALID_METADATA", metadata=["not", "a map"])
        finally:
            await nc.close()

    @async_test
    async def test_kv_simple(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST", history=5, ttl=3600)
        status = await kv.status()
        assert status.bucket == "TEST"
        assert status.values == 0
        assert status.history == 5
        assert status.ttl == 3600

        seq = await kv.put("hello", b"world")
        assert seq == 1

        entry = await kv.get("hello")
        assert "hello" == entry.key
        assert b"world" == entry.value

        status = await kv.status()
        assert status.values == 1

        for i in range(0, 100):
            await kv.put(f"hello.{i}", b"Hello JS KV!")

        status = await kv.status()
        assert status.values == 101

        await kv.delete("hello.1")

        status = await kv.status()
        assert status.values == 102

        # Get after delete is again a not found error.
        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("hello.1")

        assert err.value.entry.key == "hello.1"
        assert err.value.entry.revision == 102
        assert err.value.entry.value == None
        assert err.value.op == "DEL"
        await kv.purge("hello.5")

        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("hello.5")

        status = await kv.status()
        assert status.values == 102

        await kv.purge("hello.*")

        with pytest.raises(NotFoundError):
            await kv.get("hello.5")

        # Check remaining messages in the stream state.
        status = await kv.status()
        # NOTE: Behavior changed here from v2.10.9 => v2.10.10
        # then changed again around v2.10.26.
        assert status.values == 2
        # assert status.values == 1

        entry = await kv.get("hello")
        assert "hello" == entry.key
        assert b"world" == entry.value
        assert 1 == entry.revision

        # Now get the same KV via lookup.
        kv = await js.key_value("TEST")
        entry = await kv.get("hello")
        assert "hello" == entry.key
        assert b"world" == entry.value
        assert 1 == entry.revision

        status = await kv.status()
        assert status.values == 2

        for i in range(100, 200):
            await kv.put(f"hello.{i}", b"Hello JS KV!")

        status = await kv.status()
        assert status.values == 102

        with pytest.raises(NotFoundError):
            await kv.get("hello.5")

        entry = await kv.get("hello.102")
        assert "hello.102" == entry.key
        assert b"Hello JS KV!" == entry.value
        assert 107 == entry.revision

        await nc.close()

    @async_test
    async def test_not_kv(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        with pytest.raises(BucketNotFoundError):
            await js.key_value(bucket="TEST2")

        await js.add_stream(name="KV_TEST3")

        with pytest.raises(BadBucketError):
            await js.key_value(bucket="TEST3")

    @async_test
    async def test_bucket_name_validation(self):
        nc = await nats.connect()
        js = nc.jetstream()

        invalid_bucket_names = [
            " x y",
            "x ",
            "x!",
            "xx$",
            "*",
            ">",
            "x.>",
            "x.*",
            ".",
            ".x",
            ".x.",
            "x.",
        ]

        for bucket_name in invalid_bucket_names:
            with self.subTest(bucket_name):
                with pytest.raises(InvalidBucketNameError):
                    await js.create_key_value(bucket=bucket_name, history=5, ttl=3600)

                with pytest.raises(InvalidBucketNameError):
                    await js.key_value(bucket_name)

                with pytest.raises(InvalidBucketNameError):
                    await js.delete_key_value(bucket_name)

    @async_test
    async def test_key_validation(self):
        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST", history=5, ttl=3600)
        invalid_keys = [
            " x y",
            "x ",
            "x!",
            "xx$",
            "*",
            ">",
            "x.>",
            "x.*",
            ".",
            ".x",
            ".x.",
            "x.",
        ]

        for key in invalid_keys:
            with self.subTest(key):
                # Invalid put (empty)
                with pytest.raises(InvalidKeyError):
                    await kv.put(key, b"")

                with pytest.raises(InvalidKeyError):
                    await kv.get(key)

                with pytest.raises(InvalidKeyError):
                    await kv.update(key, b"")

    @async_test
    async def test_key_validation_bypass(self):
        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST", history=5, ttl=3600)
        invalid_keys = [
            "x!",
            "x.>",
            "x.*",
        ]

        for key in invalid_keys:
            with self.subTest(key):
                # Should succeed with validate_keys=False
                seq = await kv.put(key, b"test_value", validate_keys=False)
                assert seq > 0

                # Should be able to get with validate_keys=False
                entry = await kv.get(key, validate_keys=False)
                assert entry.value == b"test_value"

                # Should be able to update with validate_keys=False
                seq2 = await kv.update(key, b"updated_value", last=seq, validate_keys=False)
                assert seq2 > seq

                # Should be able to delete with validate_keys=False
                result = await kv.delete(key, validate_keys=False)
                assert result is True

                # Should still fail with default validate_keys=True
                with pytest.raises(InvalidKeyError):
                    await kv.put(key, b"fail")

                with pytest.raises(InvalidKeyError):
                    await kv.get(key)

    @async_test
    async def test_kv_basic(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        with pytest.raises(nats.js.errors.InvalidBucketNameError):
            await js.create_key_value(bucket="notok!")

        bucket = "TEST"
        kv = await js.create_key_value(bucket=bucket, history=5, ttl=3600, description="Basic KV", direct=False)
        status = await kv.status()

        si = await js.stream_info("KV_TEST")
        config = si.config
        assert config.description == "Basic KV"
        assert config.subjects == ["$KV.TEST.>"]

        # Check server version for some of these.
        assert config.allow_rollup_hdrs == True
        assert config.deny_delete == True
        assert config.deny_purge == False
        assert config.discard == "new"
        assert config.duplicate_window == 120.0
        assert config.max_age == 3600.0
        assert config.max_bytes == -1
        assert config.max_consumers == -1
        assert config.max_msg_size == -1
        assert config.max_msgs == -1
        assert config.max_msgs_per_subject == 5
        assert config.mirror == None
        assert config.no_ack == False
        assert config.num_replicas == 1
        assert config.placement == None
        assert config.retention == "limits"
        assert config.sealed == False
        assert config.sources == None
        assert config.storage == "file"
        assert config.template_owner == None

        assert config.allow_direct == False

        # Nothing from start
        with pytest.raises(KeyNotFoundError):
            await kv.get("name")

        # Simple Put
        revision = await kv.put("name", b"alice")
        assert revision == 1

        # Simple Get
        result = await kv.get("name")
        assert result.revision == 1
        assert result.value == b"alice"

        # Delete
        ok = await kv.delete("name")
        assert ok

        # Deleting then getting again should be a not found error still,
        # although internally this is a KeyDeletedError.
        with pytest.raises(KeyNotFoundError):
            await kv.get("name")

        # Recreate with different name.
        revision = await kv.create("name", b"bob")
        assert revision == 3

        # Expect last revision to be 4
        with pytest.raises(BadRequestError):
            await kv.delete("name", last=4)

        # Correct revision should work.
        ok = await kv.delete("name", last=3)
        assert ok

        # Conditional Updates.
        revision = await kv.update("name", b"hoge", last=4)
        assert revision == 5

        # Should fail since revision number not the latest.
        with pytest.raises(BadRequestError):
            await kv.update("name", b"hoge", last=3)

        # Update with correct latest.
        revision = await kv.update("name", b"fuga", last=revision)
        assert revision == 6

        # Create a different key.
        revision = await kv.create("age", b"2038")
        assert revision == 7

        # Get current.
        entry = await kv.get("age")
        assert entry.value == b"2038"
        assert entry.revision == 7

        # Update the new key.
        revision = await kv.update("age", b"2039", last=revision)
        assert revision == 8

        # Get latest.
        entry = await kv.get("age")
        assert entry.value == b"2039"
        assert entry.revision == 8

        # Internally uses get msg API instead of get last msg.
        entry = await kv.get("age", revision=7)
        assert entry.value == b"2038"
        assert entry.revision == 7

        # Getting past keys with the wrong expected subject is an error.
        with pytest.raises(KeyNotFoundError) as err:
            entry = await kv.get("age", revision=6)
            assert entry.value == b"fuga"
            assert entry.revision == 6
        assert str(err.value) == "nats: key not found: expected '$KV.TEST.age', but got '$KV.TEST.name'"

        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("age", revision=5)

        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("age", revision=4)

        entry = await kv.get("name", revision=3)
        assert entry.value == b"bob"

        with pytest.raises(KeyWrongLastSequenceError, match="nats: wrong last sequence: 8"):
            await kv.create("age", b"1")

        # Now let's delete and recreate.
        await kv.delete("age", last=8)
        await kv.create("age", b"final")

        with pytest.raises(KeyWrongLastSequenceError, match="nats: wrong last sequence: 10"):
            await kv.create("age", b"1")

        entry = await kv.get("age")
        assert entry.revision == 10

    @async_test
    async def test_kv_delete_with_wrong_last_revision(self):
        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_DELETE_LAST", history=5)
        seq = await kv.put("key", b"value")
        await kv.put("key", b"newer")

        with pytest.raises(KeyWrongLastSequenceError, match="nats: wrong last sequence: 2"):
            await kv.delete("key", last=seq)

        entry = await kv.get("key")
        assert entry.value == b"newer"

        assert await kv.delete("key", last=entry.revision)
        with pytest.raises(KeyNotFoundError):
            await kv.get("key")

        await nc.close()

    @async_test
    async def test_kv_direct_get_msg(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)

        version = nc.connected_server_version
        if version.major == 2 and version.minor < 9:
            pytest.skip("KV Direct feature requires nats-server v2.9.0")

        js = nc.jetstream()

        bucket = "TEST"
        kv = await js.create_key_value(bucket=bucket, history=5, ttl=3600, description="Direct KV", direct=True)

        si = await js.stream_info("KV_TEST")
        config = si.config
        assert config.description == "Direct KV"
        assert config.subjects == ["$KV.TEST.>"]
        await kv.create("A", b"1")
        await kv.create("B", b"2")
        await kv.create("C", b"3")
        await kv.create("D", b"4")
        await kv.create("E", b"5")
        await kv.create("F", b"6")

        await kv.put("C", b"33")
        await kv.put("D", b"44")
        await kv.put("C", b"333")

        # Check with low level msg APIs.

        msg = await js.get_msg("KV_TEST", seq=1, direct=True)
        assert msg.data == b"1"
        assert isinstance(msg.time, datetime.datetime)
        assert msg.time.tzinfo is not None

        # last by subject
        msg = await js.get_msg("KV_TEST", subject="$KV.TEST.C", direct=True)
        assert msg.data == b"333"

        # next by subject
        msg = await js.get_msg("KV_TEST", seq=4, next=True, subject="$KV.TEST.C", direct=True)
        assert msg.data == b"33"

        # next by subject without a sequence starts from the beginning
        msg = await js.get_msg("KV_TEST", next=True, subject="$KV.TEST.C", direct=True)
        assert msg.data == b"3"

        await nc.close()

    @async_test
    async def test_kv_direct(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        version = nc.connected_server_version
        if version.major == 2 and version.minor < 9:
            pytest.skip("KV Direct feature requires nats-server v2.9.0")

        bucket = "TEST"
        await js.create_key_value(
            bucket=bucket,
            history=5,
            ttl=3600,
            description="Explicit Direct KV",
            direct=True,
        )
        kv = await js.key_value(bucket=bucket)
        status = await kv.status()

        si = await js.stream_info("KV_TEST")
        config = si.config
        assert config.description == "Explicit Direct KV"
        assert config.subjects == ["$KV.TEST.>"]

        # Check server version for some of these.
        assert config.allow_rollup_hdrs == True
        assert config.allow_direct == True
        assert config.deny_delete == True
        assert config.deny_purge == False
        assert config.discard == "new"
        assert config.duplicate_window == 120.0
        assert config.max_age == 3600.0
        assert config.max_bytes == -1
        assert config.max_consumers == -1
        assert config.max_msg_size == -1
        assert config.max_msgs == -1
        assert config.max_msgs_per_subject == 5
        assert config.mirror == None
        assert config.no_ack == False
        assert config.num_replicas == 1
        assert config.placement == None
        assert config.retention == "limits"
        assert config.sealed == False
        assert config.sources == None
        assert config.storage == "file"
        assert config.template_owner == None

        # Nothing from start
        with pytest.raises(KeyNotFoundError):
            await kv.get("name")

        # Simple Put
        revision = await kv.put("name", b"alice")
        assert revision == 1

        # Simple Get
        result = await kv.get("name")
        assert result.revision == 1
        assert result.value == b"alice"

        # Delete
        ok = await kv.delete("name")
        assert ok

        # Deleting then getting again should be a not found error still,
        # although internally this is a KeyDeletedError.
        with pytest.raises(KeyNotFoundError):
            await kv.get("name")

        # Recreate with different name.
        revision = await kv.create("name", b"bob")
        assert revision == 3

        # Expect last revision to be 4
        with pytest.raises(BadRequestError):
            await kv.delete("name", last=4)

        # Correct revision should work.
        ok = await kv.delete("name", last=3)
        assert ok

        # Conditional Updates.
        revision = await kv.update("name", b"hoge", last=4)
        assert revision == 5

        # Should fail since revision number not the latest.
        with pytest.raises(BadRequestError):
            await kv.update("name", b"hoge", last=3)

        # Update with correct latest.
        revision = await kv.update("name", b"fuga", last=revision)
        assert revision == 6

        # Create a different key.
        revision = await kv.create("age", b"2038")
        assert revision == 7

        # Get current.
        entry = await kv.get("age")
        assert entry.value == b"2038"
        assert entry.revision == 7

        # Update the new key.
        revision = await kv.update("age", b"2039", last=revision)
        assert revision == 8

        # Get latest.
        entry = await kv.get("age")
        assert entry.value == b"2039"
        assert entry.revision == 8

        # Internally uses get msg API instead of get last msg.
        entry = await kv.get("age", revision=7)
        assert entry.value == b"2038"
        assert entry.revision == 7

        # Getting past keys with the wrong expected subject is an error.
        with pytest.raises(KeyNotFoundError) as err:
            entry = await kv.get("age", revision=6)
            assert entry.value == b"fuga"
            assert entry.revision == 6
        assert str(err.value) == "nats: key not found: expected '$KV.TEST.age', but got '$KV.TEST.name'"

        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("age", revision=5)

        with pytest.raises(KeyNotFoundError) as err:
            await kv.get("age", revision=4)

        entry = await kv.get("name", revision=3)
        assert entry.value == b"bob"

        with pytest.raises(KeyWrongLastSequenceError, match="nats: wrong last sequence: 8"):
            await kv.create("age", b"1")

        # Now let's delete and recreate.
        await kv.delete("age", last=8)
        await kv.create("age", b"final")

        with pytest.raises(KeyWrongLastSequenceError, match="nats: wrong last sequence: 10"):
            await kv.create("age", b"1")

        entry = await kv.get("age")
        assert entry.revision == 10

        with pytest.raises(Error) as err:
            await js.add_stream(name="mirror", mirror_direct=True)
        assert err.value.err_code == 10052
        assert err.value.description == "stream has no mirror but does have mirror direct"

        await nc.close()

    @async_test
    async def test_kv_watch(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="WATCH")
        status = await kv.status()

        # Same as watch all the updates.
        w = await kv.watchall()

        # First update when there are no pending entries will be None
        # to mark that there are no more pending updates.
        e = await w.updates(timeout=1)
        assert e is None

        await kv.create("name", b"alice:1")
        e = await w.updates()
        assert e.delta == 0
        assert e.key == "name"
        assert e.value == b"alice:1"
        assert e.revision == 1

        await kv.put("name", b"alice:2")
        e = await w.updates()
        assert e.key == "name"
        assert e.value == b"alice:2"
        assert e.revision == 2

        await kv.put("name", b"alice:3")
        e = await w.updates()
        assert e.key == "name"
        assert e.value == b"alice:3"
        assert e.revision == 3

        await kv.put("age", b"22")
        e = await w.updates()
        assert e.key == "age"
        assert e.value == b"22"
        assert e.revision == 4

        await kv.put("age", b"33")
        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.key == "age"
        assert e.value == b"33"
        assert e.revision == 5

        await kv.delete("age")
        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.key == "age"
        assert e.value == b""
        assert e.revision == 6
        assert e.operation == "DEL"

        await kv.purge("name")
        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.key == "name"
        assert e.value == b""
        assert e.revision == 7
        assert e.operation == "PURGE"

        # No new updates at this point...
        with pytest.raises(TimeoutError):
            await w.updates(timeout=0.5)

        # Stop the watcher.
        await w.stop()

        # Now try wildcard matching and make sure we only get last value when starting.
        await kv.create("new", b"hello world")
        await kv.put("t.name", b"a")
        await kv.put("t.name", b"b")
        await kv.put("t.age", b"c")
        await kv.put("t.age", b"d")
        await kv.put("t.a", b"a")
        await kv.put("t.b", b"b")

        # Will only get last values of the matching keys.
        w = await kv.watch("t.*")

        # There are values present so None is _not_ sent to as an update.
        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.delta == 3
        assert e.key == "t.name"
        assert e.value == b"b"
        assert e.revision == 10
        assert e.operation == None

        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.delta == 2
        assert e.key == "t.age"
        assert e.value == b"d"
        assert e.revision == 12
        assert e.operation == None

        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.delta == 1
        assert e.key == "t.a"
        assert e.value == b"a"
        assert e.revision == 13
        assert e.operation == None

        # Consume next pending update.
        e = await w.updates()
        assert e.bucket == "WATCH"
        assert e.delta == 0
        assert e.key == "t.b"
        assert e.value == b"b"
        assert e.revision == 14
        assert e.operation == None

        # There are no more updates so client will be sent a marker to signal
        # that there are no more updates.
        e = await w.updates()
        assert e is None

        # After getting the None marker, subsequent watch attempts will be a timeout error.
        with pytest.raises(TimeoutError):
            await w.updates(timeout=1)

        await kv.put("t.hello", b"hello world")
        e = await w.updates()
        assert e.delta == 0
        assert e.key == "t.hello"
        assert e.revision == 15

        # Default watch timeout should 5 minutes
        ci = await js.consumer_info("KV_WATCH", w._sub._consumer)
        assert ci.config.inactive_threshold == 300.0

        # Setup new watch with a custom inactive_threshold.
        w = await kv.watchall(inactive_threshold=10.0)
        ci = await js.consumer_info("KV_WATCH", w._sub._consumer)
        assert ci.config.inactive_threshold == 10.0

        await nc.close()

    @async_test
    async def test_kv_watcher_stop_does_not_hang_when_queue_is_full(self):
        """Regression for #898: KeyWatcher.stop() must not block when its
        internal queue is full because the consumer is not draining it."""
        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="WATCHSTOP")
        watcher = await kv.watchall()

        # Fill the watcher's bounded queue (maxsize=256) without consuming.
        queue_capacity = watcher._updates.maxsize
        for i in range(queue_capacity + 50):
            await kv.put(f"k{i}", b"v")

        # Wait for the subscription callback to saturate the queue.
        deadline = asyncio.get_running_loop().time() + 5.0
        while watcher._updates.qsize() < queue_capacity:
            if asyncio.get_running_loop().time() > deadline:
                break
            await asyncio.sleep(0.05)
        assert watcher._updates.qsize() == queue_capacity, (
            f"queue did not saturate within 5s: {watcher._updates.qsize()}/{queue_capacity}"
        )

        await asyncio.wait_for(watcher.stop(), timeout=2.0)

        await nc.close()

    @async_test
    async def test_kv_history(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="WATCHHISTORY", history=10)
        status = await kv.status()

        for i in range(0, 50):
            await kv.put("age", f"{i}".encode())

        vl = await kv.history("age")
        assert len(vl) == 10

        i = 0
        for entry in vl:
            assert entry.key == "age"
            assert entry.revision == i + 41
            assert int(entry.value) == i + 40
            i += 1

        await nc.close()

    @async_test
    async def test_kv_keys(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="KVS", history=2)
        status = await kv.status()

        with pytest.raises(NoKeysError):
            await kv.keys()

        await kv.put("a", b"1")
        await kv.put("b", b"2")
        await kv.put("a", b"11")
        await kv.put("b", b"22")
        await kv.put("a", b"111")
        await kv.put("b", b"222")

        keys = await kv.keys()
        assert len(keys) == 2
        assert "a" in keys and "b" in keys

        # Now delete some.
        await kv.delete("a")

        keys = await kv.keys()
        assert "a" not in keys
        assert len(keys) == 1

        await kv.purge("b")

        # No more keys.
        with pytest.raises(NoKeysError):
            await kv.keys()

        await kv.create("c", b"3")
        keys = await kv.keys()
        assert len(keys) == 1
        assert "c" in keys

        await nc.close()

    @async_test
    async def test_kv_history_too_large(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        with pytest.raises(KeyHistoryTooLargeError):
            await js.create_key_value(bucket="KVS", history=65)

        await nc.close()

    @async_test
    async def test_kv_purge_tombstones(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="KVS", history=10)

        for i in range(0, 10):
            await kv.put(f"key-{i}", f"{i}".encode())

        for i in range(0, 10):
            await kv.delete(f"key-{i}")

        await kv.put("key-last", b"101")
        await kv.purge_deletes(olderthan=-1)

        await asyncio.sleep(0.5)
        info = await js.stream_info("KV_KVS")
        assert info.state.messages == 1

        await nc.close()

    @async_test
    async def test_kv_purge_olderthan(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="KVS2", history=10)

        await kv.put("foo", "a".encode())
        await kv.put("bar", "a".encode())
        await kv.put("bar", "b".encode())
        await kv.put("foo", "b".encode())
        await kv.delete("foo")
        await asyncio.sleep(0.2)
        await kv.delete("bar")

        # All messages before purge.
        info = await js.stream_info("KV_KVS2")
        assert info.state.messages == 6

        # Remove almost all of them.
        await kv.purge_deletes(olderthan=0.1)

        await asyncio.sleep(0.5)

        # Only a single message that was already deleted should remain.
        info = await js.stream_info("KV_KVS2")
        assert info.state.messages == 1

        with pytest.raises(nats.js.errors.NoKeysError):
            await kv.history("foo")

        history = await kv.history("bar")
        assert len(history) == 1
        entry = history[0]
        assert entry.key == "bar"
        assert entry.revision == 6
        assert entry.operation == "DEL"

        await nc.close()

    @async_test
    async def test_purge_stream(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        async def pub():
            await js.publish("foo.A", b"1")
            await js.publish("foo.C", b"1")
            await js.publish("foo.B", b"1")
            await js.publish("foo.C", b"2")

        await js.add_stream(name="foo", subjects=["foo.A", "foo.B", "foo.C"])
        await pub()

        await js.purge_stream(name="foo", seq=3)
        sub = await js.pull_subscribe("foo.*", "durable")
        info = await js.stream_info("foo")
        assert info.state.messages == 2
        msgs = await sub.fetch(5, timeout=1)
        assert len(msgs) == 2
        assert msgs[0].subject == "foo.B"
        assert msgs[1].subject == "foo.C"
        await js.publish(
            "foo.C",
            b"3",
            headers={nats.js.api.Header.EXPECTED_LAST_SUBJECT_SEQUENCE: "4"},
        )

        await nc.close()

    @async_test
    async def test_kv_placement(self):
        nc = await nats.connect()
        js = nc.jetstream()

        placement = nats.js.api.Placement(tags=["kv"])
        await js.create_key_value(bucket="TEST_PLACEMENT", placement=placement)
        sinfo = await js.stream_info("KV_TEST_PLACEMENT")
        assert sinfo.config.placement == placement

        await nc.close()

    @async_test
    async def test_kv_republish(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_UPDATE", republish=nats.js.api.RePublish(src=">", dest="bar.>"))
        status = await kv.status()
        sinfo = await js.stream_info("KV_TEST_UPDATE")
        assert sinfo.config.republish is not None

        sub = await nc.subscribe("bar.>")
        await kv.put("hello.world", b"Hello World!")
        msg = await sub.next_msg()
        assert msg.data == b"Hello World!"
        assert msg.headers.get("Nats-Msg-Size", None) == None
        await sub.unsubscribe()

        kv = await js.create_key_value(
            bucket="TEST_UPDATE_HEADERS",
            republish=nats.js.api.RePublish(
                src=">",
                dest="quux.>",
                headers_only=True,
            ),
        )
        sub = await nc.subscribe("quux.>")
        await kv.put("hello.world", b"Hello World!")
        msg = await sub.next_msg()
        assert msg.data == b""
        assert msg.headers["Nats-Sequence"] == "1"
        assert msg.headers["Nats-Msg-Size"] == "12"
        assert msg.headers["Nats-Stream"] == "KV_TEST_UPDATE_HEADERS"
        await sub.unsubscribe()
        await nc.close()

    @async_test
    async def test_keys_with_filters(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create a KV bucket for testing
        kv = await js.create_key_value(bucket="TEST_LOGGING", history=5, ttl=3600)

        # Add keys to the bucket
        await kv.put("hello", b"world")
        await kv.put("greeting", b"hi")

        # Test with filters (fetch keys with "hello" or "greet")
        filtered_keys = await kv.keys(filters=["hello", "greet"])
        assert "hello" in filtered_keys
        assert "greeting" in filtered_keys

        # Clean up
        await nc.close()

    @async_test
    async def test_kv_create_with_ttl(self):
        """Test that create() supports msg_ttl parameter"""
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("per-message TTL requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # Create a KV bucket
        kv = await js.create_key_value(bucket="TEST_TTL_CREATE", history=5)

        # Create a key with TTL of 2 seconds
        seq = await kv.create("age", b"30", msg_ttl=2.0)
        assert seq == 1

        # Key should exist immediately
        entry = await kv.get("age")
        assert entry.key == "age"
        assert entry.value == b"30"
        assert entry.revision == 1

        # Wait for TTL to expire (2 seconds + buffer)
        await asyncio.sleep(2.5)

        # Key should be gone after TTL expires
        with pytest.raises(KeyNotFoundError):
            await kv.get("age")

        await nc.close()

    @async_test
    async def test_kv_purge_with_ttl(self):
        """Test that purge() supports msg_ttl parameter for the purge marker"""
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("per-message TTL requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # Create a KV bucket
        kv = await js.create_key_value(bucket="TEST_TTL_PURGE", history=10)

        # Put a key
        seq = await kv.put("name", b"alice")
        assert seq == 1

        # Purge with TTL of 2 seconds on the purge marker
        await kv.purge("name", msg_ttl=2.0)

        # Key should be purged immediately
        with pytest.raises(KeyNotFoundError):
            await kv.get("name")

        # The purge marker should exist in the stream
        # We can verify by checking stream info - there should be a message
        status = await kv.status()
        # After purge, there should still be a marker message
        assert status.values >= 1

        # Wait for the purge marker TTL to expire (2 seconds + buffer)
        await asyncio.sleep(2.5)

        # The marker itself should now be removed from the stream
        # Note: This behavior depends on server version and configuration

        await nc.close()

    @async_test
    async def test_kv_put_no_ttl(self):
        """Test that put() does NOT support TTL (should not have msg_ttl parameter)"""
        nc = await nats.connect()
        js = nc.jetstream()

        # Create a KV bucket
        kv = await js.create_key_value(bucket="TEST_NO_TTL_PUT", history=5)

        # Put should work normally without TTL
        seq = await kv.put("key1", b"value1")
        assert seq == 1

        # Verify put() method signature doesn't accept msg_ttl
        # This is a compile-time check - if this test compiles, the signature is correct
        sig = inspect.signature(kv.put)
        params = list(sig.parameters.keys())
        assert "msg_ttl" not in params, "put() should not accept msg_ttl parameter"

        await nc.close()

    @async_test
    async def test_kv_update_no_direct_ttl(self):
        """Test that update() does not expose TTL for direct use"""
        nc = await nats.connect()
        js = nc.jetstream()

        # Create a KV bucket
        kv = await js.create_key_value(bucket="TEST_NO_TTL_UPDATE", history=5)

        # Put initial value
        seq = await kv.put("counter", b"1")
        assert seq == 1

        # Update should work normally
        seq = await kv.update("counter", b"2", last=1)
        assert seq == 2

        entry = await kv.get("counter")
        assert entry.value == b"2"

        await nc.close()

    @async_test
    async def test_kv_delete_msg_ttl_deprecation(self):
        """delete() accepts msg_ttl for backwards compatibility but emits a DeprecationWarning."""
        import warnings

        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_DELETE_DEPRECATED_TTL", history=5)
        await kv.put("k", b"v")

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            assert await kv.delete("k", msg_ttl=60.0) is True

        deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert deprecations, "expected DeprecationWarning for msg_ttl on delete"
        assert "msg_ttl on delete()" in str(deprecations[0].message)

        await nc.close()

    @async_test
    async def test_kv_list_keys(self):
        """Test list_keys method with server-side NATS pattern filtering"""
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create a KV bucket for testing
        kv = await js.create_key_value(bucket="TEST_LIST_KEYS", history=5, ttl=3600)

        # Add various keys with different prefixes
        await kv.put("user.alice", b"alice_data")
        await kv.put("user.bob", b"bob_data")
        await kv.put("admin.charlie", b"charlie_data")
        await kv.put("guest.dave", b"dave_data")
        await kv.put("config.setting1", b"value1")

        # Test 1: Get all keys
        all_keys = await kv.list_keys()
        assert len(all_keys) == 5
        assert "user.alice" in all_keys
        assert "admin.charlie" in all_keys

        # Test 2: Filter with multiple NATS patterns
        filtered_keys = await kv.list_keys(filters=["user.*", "admin.*"])
        assert len(filtered_keys) == 3
        assert "user.alice" in filtered_keys
        assert "user.bob" in filtered_keys
        assert "admin.charlie" in filtered_keys
        assert "guest.dave" not in filtered_keys
        assert "config.setting1" not in filtered_keys

        # Test 3: Filter with single pattern
        config_keys = await kv.list_keys(filters=["config.*"])
        assert len(config_keys) == 1
        assert "config.setting1" in config_keys

        # Test 4: Filter with exact match
        exact_keys = await kv.list_keys(filters=["user.alice"])
        assert len(exact_keys) == 1
        assert "user.alice" in exact_keys

        # Clean up
        await nc.close()

    @async_test
    async def test_kv_watch_filtered(self):
        """Test watch_filtered method with server-side filtering using NATS patterns"""
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create a KV bucket for testing
        kv = await js.create_key_value(bucket="TEST_WATCH_FILTERED", history=5, ttl=3600)

        # Add various keys with different prefixes
        await kv.put("user.alice", b"alice_data")
        await kv.put("user.bob", b"bob_data")
        await kv.put("admin.charlie", b"charlie_data")
        await kv.put("guest.dave", b"dave_data")
        await kv.put("config.setting1", b"value1")

        # Test 1: Watch multiple patterns with wildcard
        watcher = await kv.watch_filtered(
            keys=["user.*", "admin.*"],
            ignore_deletes=True,
            meta_only=True,
        )

        received_keys = []
        async for entry in watcher:
            if not entry:
                break
            received_keys.append(entry.key)

        await watcher.stop()

        # Should only receive user.* and admin.* keys, not guest.* or config.*
        assert "user.alice" in received_keys
        assert "user.bob" in received_keys
        assert "admin.charlie" in received_keys
        assert "guest.dave" not in received_keys
        assert "config.setting1" not in received_keys

        # Test 2: Watch single pattern
        watcher2 = await kv.watch_filtered(
            keys=["config.*"],
            ignore_deletes=True,
            meta_only=True,
        )

        received_keys2 = []
        async for entry in watcher2:
            if not entry:
                break
            received_keys2.append(entry.key)

        await watcher2.stop()

        # Should only receive config.* keys
        assert "config.setting1" in received_keys2
        assert "user.alice" not in received_keys2
        assert len(received_keys2) == 1

        # Test 3: Watch with exact key match
        watcher3 = await kv.watch_filtered(
            keys=["user.alice"],
            ignore_deletes=True,
            meta_only=True,
        )

        received_keys3 = []
        async for entry in watcher3:
            if not entry:
                break
            received_keys3.append(entry.key)

        await watcher3.stop()

        # Should only receive exact match
        assert "user.alice" in received_keys3
        assert "user.bob" not in received_keys3
        assert len(received_keys3) == 1

        # Clean up
        await nc.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers, expected",
    [
        ({"Nats-Marker-Reason": "MaxAge"}, "PURGE"),
        ({"Nats-Marker-Reason": "Purge"}, "PURGE"),
        ({"Nats-Marker-Reason": "Remove"}, "DEL"),
        ({"KV-Operation": "DEL", "Nats-Marker-Reason": "Purge"}, "DEL"),
        ({"KV-Operation": "PURGE", "Nats-Marker-Reason": "Remove"}, "PURGE"),
        (None, None),
    ],
)
async def test_kv_marker_get_and_watch_agree(headers, expected):
    js = mock.Mock(_prefix=nats.js.api.DEFAULT_PREFIX)
    msg = mock.Mock(subject="$KV.TEST.key", data=b"value", seq=1, headers=headers, header=headers)
    msg.metadata.num_pending = 0
    js.get_msg = mock.AsyncMock(return_value=msg)
    sub = mock.Mock(delivered=0, unsubscribe=mock.AsyncMock())
    sub.consumer_info = mock.AsyncMock(return_value=mock.Mock(num_pending=1))
    js.subscribe = mock.AsyncMock(return_value=sub)
    kv = nats.js.kv.KeyValue("TEST", "KV_TEST", "$KV.TEST.", js, direct=False)

    if expected is None:
        assert (await kv.get("key")).value == b"value"
    else:
        with pytest.raises(nats.js.errors.KeyNotFoundError) as exc:
            await kv.get("key")
        assert exc.value.op == expected

    watcher = await kv.watch("key")
    try:
        deliver = js.subscribe.call_args.kwargs["cb"]
        await deliver(msg)
        assert (await watcher.updates(timeout=1)).operation == expected
        assert await watcher.updates(timeout=1) is None
    finally:
        await watcher.stop()


class KVLimitMarkerTTLTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_kv_limit_marker_ttl_roundtrip(self):
        """limit_marker_ttl is stored as subject_delete_marker_ttl on the stream."""
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if not (server_version.major > 2 or (server_version.major == 2 and server_version.minor >= 11)):
            pytest.skip("limit_marker_ttl requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_MARKER_ROUNDTRIP", limit_marker_ttl=60.0)

        stream_info = await js.stream_info("KV_TEST_MARKER_ROUNDTRIP")
        assert stream_info.config.subject_delete_marker_ttl == 60.0

        await nc.close()

    @async_long_test
    async def test_kv_get_and_create_after_expiry(self):
        """An expired key is not found, and can be created again, while its marker remains."""
        nc = await nats.connect()
        server_version = nc.connected_server_version
        if (server_version.major, server_version.minor) < (2, 11):
            await nc.close()
            pytest.skip("limit_marker_ttl requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        for direct in (False, True):
            with self.subTest(direct=direct):
                kv = await js.create_key_value(bucket=f"TEST_EXPIRED_{direct}", limit_marker_ttl=60.0, direct=direct)
                watcher = await kv.watch("lock")
                await kv.create("lock", b"first", msg_ttl=1.0)

                marker = None
                while marker is None or marker.operation != "PURGE":
                    marker = await watcher.updates(timeout=10)
                await watcher.stop()

                with pytest.raises(KeyNotFoundError):
                    await kv.get("lock")

                revision = await kv.create("lock", b"second")
                assert revision == marker.revision + 1
                entry = await kv.get("lock")
                assert entry.value == b"second"

        await nc.close()

    @async_test
    async def test_kv_limit_marker_ttl_bucket_status(self):
        """BucketStatus.marker_ttl reflects subject_delete_marker_ttl from stream config."""
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if not (server_version.major > 2 or (server_version.major == 2 and server_version.minor >= 11)):
            pytest.skip("limit_marker_ttl requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_MARKER_STATUS", limit_marker_ttl=30.0)
        status = await kv.status()
        assert status.marker_ttl == 30.0

        await nc.close()

    @async_test
    async def test_kv_no_limit_marker_ttl_status_is_none(self):
        """BucketStatus.marker_ttl is None when limit_marker_ttl was not set."""
        nc = await nats.connect()
        js = nc.jetstream()

        kv = await js.create_key_value(bucket="TEST_NO_MARKER")
        status = await kv.status()
        assert status.marker_ttl is None

        await nc.close()

    @async_test
    async def test_kv_limit_marker_ttl_watcher_observes_expiry(self):
        """Watcher receives a DEL/PURGE entry when a key expires via msg_ttl."""
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("limit_marker_ttl requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # Create bucket with 3-second marker lifetime so markers outlive the test
        kv = await js.create_key_value(bucket="TEST_MARKER_WATCHER", limit_marker_ttl=3.0)

        # Create a key that expires in 1 second
        await kv.create("age", b"30", msg_ttl=1.0)

        # Attach watcher with history so we see the initial value first
        watcher = await kv.watch("age", include_history=True)

        # First entry: the current value (not yet expired)
        entry = await watcher.updates(timeout=3.0)
        assert entry is not None
        assert entry.key == "age"
        assert entry.value == b"30"
        assert entry.operation is None

        # None marker: initial state is delivered
        none_entry = await watcher.updates(timeout=3.0)
        assert none_entry is None

        # Wait for the 1s TTL to expire
        await asyncio.sleep(1.5)

        # Watcher must receive a purge marker placed by the server.
        # nats-server 2.11+ uses Nats-Marker-Reason: MaxAge (mapped to PURGE by the client).
        expiry_entry = await watcher.updates(timeout=5.0)
        assert expiry_entry is not None
        assert expiry_entry.key == "age"
        assert expiry_entry.operation == "PURGE"

        await watcher.stop()
        await nc.close()


@pytest.mark.parametrize("link_depth", [0, 1, 2])
@pytest.mark.parametrize("output", ["memory", "binary", "text"])
async def test_object_get_preserves_link_destination(link_depth, output):
    from nats.js.object_store import ObjectStore

    chunks = [b"\x00first", b"\xfflast"]
    payload = b"".join(chunks)
    js = mock.Mock()
    stores = {f"bucket{i}": ObjectStore(f"bucket{i}", f"OBJ_bucket{i}", js) for i in range(link_depth + 1)}
    infos = {
        "OBJ_bucket0": api.ObjectInfo(
            name="file",
            bucket="bucket0",
            nuid="data",
            size=len(payload),
            chunks=len(chunks),
            digest="SHA-256=" + base64.urlsafe_b64encode(sha256(payload).digest()).decode(),
        )
    }
    for i in range(1, link_depth + 1):
        infos[f"OBJ_bucket{i}"] = api.ObjectInfo(
            name="file",
            bucket=f"bucket{i}",
            nuid=f"link{i}",
            size=0,
            options=api.ObjectMetaOptions(link=api.ObjectLink(bucket=f"bucket{i - 1}", name="file")),
        )

    js.object_store = mock.AsyncMock(side_effect=stores.__getitem__)
    js.get_last_msg = mock.AsyncMock(
        side_effect=lambda stream, subject: api.RawStreamMsg(data=json.dumps(infos[stream].as_dict()).encode())
    )

    async def messages():
        for i, chunk in enumerate(chunks, 1):
            yield Msg(
                _client=None,
                data=chunk,
                reply=f"$JS.ACK.OBJ_bucket0.consumer.1.{i}.{i}.1000000000.{len(chunks) - i}",
            )

    sub = mock.Mock(_message_iterator=messages(), unsubscribe=mock.AsyncMock())
    js.subscribe = mock.AsyncMock(return_value=sub)

    with io.BytesIO() as destination:
        writer = None
        if output == "binary":
            writer = destination
        elif output == "text":
            writer = io.TextIOWrapper(destination, encoding="utf-8")
        try:
            result = await stores[f"bucket{link_depth}"].get("file", writeinto=writer)
            if writer is None:
                assert result.data == payload
            else:
                assert destination.getvalue() == payload
                assert result.data == b""
            assert result.info.name == "file"
            assert result.info.bucket == "bucket0"
            js.subscribe.assert_awaited_once_with(
                subject="$O.bucket0.C.data", stream="OBJ_bucket0", ordered_consumer=True
            )
            sub.unsubscribe.assert_awaited_once_with()
        finally:
            if output == "text":
                writer.detach()


class ObjectStoreTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_object_basics(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        with pytest.raises(nats.js.errors.InvalidBucketNameError):
            await js.create_object_store(bucket="notok!")

        # The bucket name can come from the config, or override it.
        config = nats.js.api.ObjectStoreConfig(bucket="CONFIG", description="from config")
        obs = await js.create_object_store(config=config)
        assert obs._stream == "OBJ_CONFIG"
        assert (await obs.status()).description == "from config"
        obs = await js.create_object_store("OVERRIDE", config=config)
        assert obs._stream == "OBJ_OVERRIDE"
        assert config.bucket == "CONFIG"

        obs = await js.create_object_store(bucket="OBJS", description="testing")
        assert obs._name == "OBJS"
        assert obs._stream == "OBJ_OBJS"

        # Check defaults.
        status = await obs.status()
        sinfo = status.stream_info
        assert sinfo.config.name == "OBJ_OBJS"
        assert sinfo.config.description == "testing"
        assert sinfo.config.subjects == ["$O.OBJS.C.>", "$O.OBJS.M.>"]
        assert sinfo.config.retention == "limits"
        assert sinfo.config.max_consumers == -1
        assert sinfo.config.max_msgs == -1
        assert sinfo.config.max_bytes == -1
        assert sinfo.config.discard == "new"
        assert sinfo.config.max_age == 0
        assert sinfo.config.max_msgs_per_subject == -1
        assert sinfo.config.max_msg_size == -1
        assert sinfo.config.storage == "file"
        assert sinfo.config.num_replicas == 1
        assert sinfo.config.allow_rollup_hdrs == True
        assert sinfo.config.allow_direct == True
        assert sinfo.config.mirror_direct == False

        bucketname = "".join(random.SystemRandom().choice(string.ascii_letters) for _ in range(10))
        obs = await js.create_object_store(bucket=bucketname)
        assert obs._name == bucketname
        assert obs._stream == f"OBJ_{bucketname}"

        obs = await js.object_store(bucket=bucketname)
        assert obs._name == bucketname
        assert obs._stream == f"OBJ_{bucketname}"

        # Simple example using bytes.
        info = await obs.put("foo", b"bar")
        assert info.name == "foo"
        assert info.size == 3
        assert info.bucket == bucketname

        # Simple example using strings.
        info = await obs.put("plaintext", "lorem ipsum")
        assert info.name == "plaintext"
        assert info.size == 11
        assert info.bucket == bucketname

        # With custom metadata.
        opts = api.ObjectMetaOptions(max_chunk_size=5)
        info = await obs.put(
            "filename.txt",
            b"filevalue",
            meta=nats.js.api.ObjectMeta(
                description="filedescription",
                headers={"headername": "headerval"},
                options=opts,
            ),
        )

        filename = "filename.txt"
        filevalue = b"filevalue"
        filedesc = "filedescription"
        fileheaders = {"headername": "headerval"}
        assert info.name == filename
        assert info.bucket == obs._name
        assert info.nuid != None
        assert info.nuid != ""
        assert info.size == len(filevalue)
        assert info.chunks == 2

        h = sha256()
        h.update(filevalue)
        h.digest()
        expected_digest = f"SHA-256={base64.urlsafe_b64encode(h.digest()).decode('utf-8')}"
        assert info.digest == expected_digest
        assert info.deleted == False
        assert info.description == filedesc
        assert info.headers == fileheaders
        assert info.options == opts

        info = await obs.get_info(name=filename)
        assert info.name == filename
        assert info.bucket == obs._name
        assert info.nuid != None
        assert info.nuid != ""
        assert info.size == len(filevalue)
        assert info.chunks == 2
        assert info.digest == expected_digest
        assert info.deleted == False
        assert info.description == filedesc
        assert info.headers == fileheaders
        assert info.options == opts

        obr = await obs.get(name=filename)
        assert obr.info.name == filename
        assert obr.info.bucket == obs._name
        assert obr.info.nuid != None
        assert obr.info.nuid != ""
        assert obr.info.size == len(filevalue)
        assert obr.info.chunks == 2
        assert obr.info.digest == expected_digest
        assert obr.info.deleted == False
        assert obr.info.description == filedesc
        assert obr.info.headers == fileheaders
        assert obr.info.options == opts
        assert obr.data == filevalue

        # Deleting the object store.
        res = await js.delete_object_store(bucket=bucketname)
        assert res == True

        with pytest.raises(BucketNotFoundError):
            await js.object_store(bucket=bucketname)

        await nc.close()

    @async_test
    async def test_object_put_default_chunk_size(self):
        from nats.js.object_store import OBJ_DEFAULT_CHUNK_SIZE

        nc = await nats.connect()
        try:
            store = await nc.jetstream().create_object_store(bucket="OBJS")
            payload = b"x" * (OBJ_DEFAULT_CHUNK_SIZE + 1)
            for size in (None, 0):
                with self.subTest(max_chunk_size=size):
                    meta = nats.js.api.ObjectMeta(options=nats.js.api.ObjectMetaOptions(max_chunk_size=size))
                    info = await store.put("file", payload, meta=meta)
                    assert info.size == len(payload)
                    assert info.chunks == 2
                    result = await store.get("file")
                    assert result.info.options.max_chunk_size == OBJ_DEFAULT_CHUNK_SIZE
                    assert result.data == payload
        finally:
            await nc.close()

    @async_test
    async def test_object_big_files(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create an 8MB object.
        obs = await js.create_object_store(bucket="big")
        ls = "".join("A" for _ in range(0, 1 * 1024 * 1024 + 33))
        w = io.BytesIO(ls.encode())
        info = await obs.put("big", w)
        assert info.name == "big"
        assert info.size == 1048609
        assert info.chunks == 9
        assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        # Create actual file and put it in a bucket.
        tmp = tempfile.NamedTemporaryFile(delete=False)
        tmp.write(ls.encode())
        tmp.close()

        with open(tmp.name) as f:
            info = await obs.put("tmp", f.buffer)
            assert info.name == "tmp"
            assert info.size == 1048609
            assert info.chunks == 9
            assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        with open(tmp.name) as f:
            info = await obs.put("tmp2", f)
            assert info.name == "tmp2"
            assert info.size == 1048609
            assert info.chunks == 9
            assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        # By default this reads the complete data.
        obr = await obs.get("tmp")
        info = obr.info
        assert info.name == "tmp"
        assert info.size == 1048609
        assert info.chunks == 9
        assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        # Using a local file.
        with open("pyproject.toml") as f:
            info = await obs.put("pyproject", f.buffer)
            assert info.name == "pyproject"
            assert info.chunks == 1

        # Using a local file but not as a buffered reader.
        with open("pyproject.toml") as f:
            info = await obs.put("pyproject2", f)
            assert info.name == "pyproject2"
            assert info.chunks == 1

        # Write into file without getting complete data.
        w = tempfile.NamedTemporaryFile(delete=False)
        w.close()
        with open(w.name, "w") as f:
            obr = await obs.get("tmp", writeinto=f)
            assert obr.data == b""
            assert obr.info.size == 1048609
            assert obr.info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        w2 = tempfile.NamedTemporaryFile(delete=False)
        w2.close()
        with open(w2.name, "w") as f:
            obr = await obs.get("tmp", writeinto=f.buffer)
            assert obr.data == b""
            assert obr.info.size == 1048609
            assert obr.info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        with open(w2.name) as f:
            result = f.read(-1)
            assert len(result) == 1048609

        await nc.close()

    @async_test
    async def test_object_file_basics(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create an 8MB object.
        obs = await js.create_object_store(bucket="sample")
        ls = "".join("A" for _ in range(0, 2 * 1024 * 1024 + 33))
        w = io.BytesIO(ls.encode())
        info = await obs.put("sample", w)
        assert info.name == "sample"
        assert info.size == 2097185

        # Make sure the stream is saled.
        await obs.seal()

        status = await obs.status()
        assert status.sealed == True

        sinfo = await js.stream_info("OBJ_sample")
        assert sinfo.config.sealed == True

        # Try to replace with another file.
        tmp = tempfile.NamedTemporaryFile(delete=False)
        tmp.write(ls.encode())
        tmp.close()

        # Check simple errors.
        with pytest.raises(nats.js.errors.BadRequestError):
            with open(tmp.name) as f:
                await obs.put("tmp", f.buffer)

        with pytest.raises(nats.js.errors.NotFoundError):
            await obs.get("tmp")

        with pytest.raises(nats.js.errors.NotFoundError):
            await obs.get("")

        res = await js.delete_object_store(bucket="sample")
        assert res == True

        with pytest.raises(nats.js.errors.NotFoundError):
            await obs.get("big")

        with pytest.raises(nats.js.errors.NotFoundError):
            await js.delete_object_store(bucket="sample")

        await nc.close()

    @async_test
    async def test_object_multi_files(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        obs = await js.create_object_store(
            "TEST_FILES",
            config=nats.js.api.ObjectStoreConfig(
                description="multi_files",
            ),
        )
        await obs.put("A", b"A")
        await obs.put("B", b"B")
        await obs.put("C", b"C")

        res = await obs.get("A")
        assert res.data == b"A"
        assert res.info.digest == "SHA-256=VZrq0IJk1XldOQlxjN0Fq9SVcuhP5VWQ7vMaiKCP3_0="

        res = await obs.get("B")
        assert res.data == b"B"
        assert res.info.digest == "SHA-256=335w5QIVRPSDS77mSp43if68S-gUcN9inK1t2wMyClw="

        res = await obs.get("C")
        assert res.data == b"C"
        assert res.info.digest == "SHA-256=ayPA1fNdGxH5toPwsKYXNV3rESd9ka4JHTmcZVuHlA0="

        with open("README.md", "rb") as fp:
            await obs.put("README.md", fp)

        size = os.path.getsize("README.md")

        res = await obs.get("README.md")
        assert res.info.size == size

        await nc.close()

    @async_test
    async def test_object_watch(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        obs = await js.create_object_store(
            "TEST_FILES",
            config=nats.js.api.ObjectStoreConfig(
                description="multi_files",
            ),
        )

        watcher = await obs.watch()
        e = await watcher.updates()
        assert e == None

        await obs.put("A", b"A")
        await obs.put("B", b"B")
        await obs.put("C", b"C")

        res = await obs.get("A")
        assert res.data == b"A"
        assert res.info.digest == "SHA-256=VZrq0IJk1XldOQlxjN0Fq9SVcuhP5VWQ7vMaiKCP3_0="

        res = await obs.get("B")
        assert res.data == b"B"
        assert res.info.digest == "SHA-256=335w5QIVRPSDS77mSp43if68S-gUcN9inK1t2wMyClw="

        res = await obs.get("C")
        assert res.data == b"C"
        assert res.info.digest == "SHA-256=ayPA1fNdGxH5toPwsKYXNV3rESd9ka4JHTmcZVuHlA0="

        e = await watcher.updates()
        assert e.name == "A"
        assert e.bucket == "TEST_FILES"
        assert e.size == 1
        assert e.chunks == 1
        assert e.digest == "SHA-256=VZrq0IJk1XldOQlxjN0Fq9SVcuhP5VWQ7vMaiKCP3_0="

        e = await watcher.updates()
        assert e.name == "B"
        assert e.bucket == "TEST_FILES"
        assert e.size == 1
        assert e.chunks == 1
        assert e.digest == "SHA-256=335w5QIVRPSDS77mSp43if68S-gUcN9inK1t2wMyClw="

        e = await watcher.updates()
        assert e.name == "C"
        assert e.bucket == "TEST_FILES"
        assert e.size == 1
        assert e.chunks == 1
        assert e.digest == "SHA-256=ayPA1fNdGxH5toPwsKYXNV3rESd9ka4JHTmcZVuHlA0="

        # Expect no more updates.
        with pytest.raises(asyncio.TimeoutError):
            await watcher.updates(timeout=1)

        # Delete a bucket.
        await obs.delete("B")

        e = await watcher.updates()
        assert e.name == "B"
        assert e.deleted == True

        with pytest.raises(ObjectNotFoundError):
            await obs.get("B")

        deleted = await obs.get("B", show_deleted=True)
        assert deleted.info.name == "B"
        assert deleted.info.deleted == True

        info = await obs.put("C", b"CCC")
        assert info.name == "C"
        assert info.deleted == False

        e = await watcher.updates()
        assert e.name == "C"
        assert e.deleted == False

        res = await obs.get("C")
        assert res.data == b"CCC"

        # Update meta
        to_update_meta = res.info.meta
        to_update_meta.description = "changed"
        await obs.update_meta("C", to_update_meta)

        e = await watcher.updates()
        assert e.name == "C"
        assert e.description == "changed"

        # Try to update meta when it has already been deleted.
        deleted_meta = deleted.info.meta
        deleted_meta.description = "ng"
        with pytest.raises(ObjectDeletedError):
            await obs.update_meta("B", deleted_meta)

        # Try to update object that does not exist.
        with pytest.raises(ObjectDeletedError):
            await obs.update_meta("X", deleted_meta)

        # Update meta
        res = await obs.get("A")
        assert res.data == b"A"
        to_update_meta = res.info.meta
        to_update_meta.name = "Z"
        to_update_meta.description = "changed"
        with pytest.raises(ObjectAlreadyExists):
            await obs.update_meta("A", to_update_meta)

        await nc.close()

    @async_test
    async def test_object_list(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        obs = await js.create_object_store(
            "TEST_LIST",
            config=nats.js.api.ObjectStoreConfig(
                description="listing",
            ),
        )
        await obs.put("A", b"AAA")
        await obs.put("B", b"BBB")
        await obs.put("C", b"CCC")
        await obs.put("D", b"DDD")
        entries = await obs.list()
        assert len(entries) == 4
        assert entries[0].name == "A"
        assert entries[1].name == "B"
        assert entries[2].name == "C"
        assert entries[3].name == "D"

        await nc.close()

    @async_test
    async def test_object_aiofiles(self):
        try:
            import aiofiles
        except ImportError:
            pytest.skip("aiofiles not installed")

        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        # Create an 8MB object.
        obs = await js.create_object_store(bucket="big")
        ls = "".join("A" for _ in range(0, 1 * 1024 * 1024 + 33))
        w = io.BytesIO(ls.encode())
        info = await obs.put("big", w)
        assert info.name == "big"
        assert info.size == 1048609
        assert info.chunks == 9
        assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        # Create actual file and put it in a bucket.
        tmp = tempfile.NamedTemporaryFile(delete=False)
        tmp.write(ls.encode())
        tmp.close()

        async with aiofiles.open(tmp.name) as f:
            info = await obs.put("tmp", f)
            assert info.name == "tmp"
            assert info.size == 1048609
            assert info.chunks == 9
            assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        async with aiofiles.open(tmp.name) as f:
            info = await obs.put("tmp2", f)
            assert info.name == "tmp2"
            assert info.size == 1048609
            assert info.chunks == 9
            assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        obr = await obs.get("tmp")
        info = obr.info
        assert info.name == "tmp"
        assert info.size == 1048609
        assert len(obr.data) == info.size  # no reader reads whole file.
        assert info.chunks == 9
        assert info.digest == "SHA-256=mhT1pLyi9JlIaqwVmvt0wQp2x09kor_80Lirl4SDblA="

        # Using a local file.
        async with aiofiles.open("pyproject.toml") as f:
            info = await obs.put("pyproject", f.buffer)
            assert info.name == "pyproject"
            assert info.chunks == 1

        async with aiofiles.open("pyproject.toml") as f:
            info = await obs.put("pyproject2", f)
            assert info.name == "pyproject2"
            assert info.chunks == 1

        await nc.close()


class KVDomainTest(SingleJetStreamServerDomainTestCase):
    async def _spy_subjects(self, nc):
        """Record the subjects of every request/publish on this connection."""
        subjects = []

        orig_request = nc.request
        orig_publish = nc.publish

        async def request(subject, payload=b"", timeout=0.5, headers=None):
            subjects.append(subject)
            return await orig_request(subject, payload, timeout=timeout, headers=headers)

        async def publish(subject, payload=b"", reply="", headers=None):
            subjects.append(subject)
            return await orig_publish(subject, payload, reply=reply, headers=headers)

        nc.request = request
        nc.publish = publish
        return subjects

    @async_test
    async def test_kv_mutations_use_domain_qualified_subject(self):
        """KV mutations from a domain-scoped JetStreamContext publish to the
        domain-qualified $JS.<domain>.API.$KV.<bucket>.<key> subject.

        Regression test for https://github.com/nats-io/nats.py/issues/1010.
        """
        nc = await nats.connect()
        js = nc.jetstream(domain="test-domain")

        kv = await js.create_key_value(bucket="TEST_DOMAIN")
        subjects = await self._spy_subjects(nc)

        await kv.put("hello", b"world")
        assert subjects[-1] == "$JS.test-domain.API.$KV.TEST_DOMAIN.hello"

        await kv.create("created", b"value")
        assert subjects[-1] == "$JS.test-domain.API.$KV.TEST_DOMAIN.created"

        await kv.update("created", b"updated", last=2)
        assert subjects[-1] == "$JS.test-domain.API.$KV.TEST_DOMAIN.created"

        await kv.delete("created")
        assert subjects[-1] == "$JS.test-domain.API.$KV.TEST_DOMAIN.created"

        await kv.purge("hello")
        assert subjects[-1] == "$JS.test-domain.API.$KV.TEST_DOMAIN.hello"

        await nc.close()

    @async_test
    async def test_kv_mutations_work_over_domain(self):
        """Full KV round-trip through a domain-scoped context."""
        nc = await nats.connect()
        js = nc.jetstream(domain="test-domain")

        kv = await js.create_key_value(bucket="TEST_DOMAIN_RT")

        seq = await kv.put("hello", b"world")
        assert seq == 1

        entry = await kv.get("hello")
        assert entry.key == "hello"
        assert entry.value == b"world"

        # create on an existing key must conflict
        with pytest.raises(KeyWrongLastSequenceError):
            await kv.create("hello", b"again")

        # create + update with CAS
        seq = await kv.create("created", b"value")
        assert seq == 2
        seq = await kv.update("created", b"updated", last=2)
        assert seq == 3

        # stale CAS fails
        with pytest.raises(KeyWrongLastSequenceError):
            await kv.update("created", b"stale", last=2)

        # delete
        await kv.delete("created")
        with pytest.raises(KeyNotFoundError):
            await kv.get("created")

        # purge
        await kv.purge("hello")
        with pytest.raises(KeyNotFoundError):
            await kv.get("hello")

        await nc.close()

    @async_test
    async def test_kv_binding_via_key_value_uses_domain(self):
        """A KeyValue bound through key_value() on a domain context mutates
        through the domain-qualified subject too."""
        nc = await nats.connect()
        js = nc.jetstream(domain="test-domain")

        await js.create_key_value(bucket="TEST_DOMAIN_LOOKUP")
        kv = await js.key_value("TEST_DOMAIN_LOOKUP")

        seq = await kv.put("hello", b"world")
        assert seq == 1

        entry = await kv.get("hello")
        assert entry.value == b"world"

        await kv.delete("hello")
        with pytest.raises(KeyNotFoundError):
            await kv.get("hello")

        await nc.close()


class ConsumerReplicasTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_number_of_consumer_replicas(self):
        nc = await nats.connect()

        js = nc.jetstream()
        await js.add_stream(name="TESTREPLICAS", subjects=["test.replicas"])
        for i in range(0, 10):
            await js.publish("test.replicas", f"{i}".encode())

        # Create consumer
        config = nats.js.api.ConsumerConfig(num_replicas=1, durable_name="mycons")
        cons = await js.add_consumer(stream="TESTREPLICAS", config=config)

        assert cons.config.num_replicas == 1

        await nc.close()


class AccountLimitsTest(SingleJetStreamServerLimitsTestCase):
    @async_test
    async def test_account_limits(self):
        nc = await nats.connect()

        js = nc.jetstream()

        with pytest.raises(BadRequestError) as err:
            await js.add_stream(name="limits", subjects=["limits"])
        assert err.value.err_code == 10113
        assert err.value.description == "account requires a stream config to have max bytes set"

        with pytest.raises(BadRequestError) as err:
            await js.add_stream(name="limits", subjects=["limits"], max_bytes=65536)
        assert err.value.err_code == 10122
        assert err.value.description == "stream max bytes exceeds account limit max stream bytes"

        si = await js.add_stream(name="limits", subjects=["limits"], max_bytes=128)
        assert si.config.max_bytes == 128

        await js.publish("limits", b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
        si = await js.stream_info("limits")
        assert si.state.messages == 1

        for i in range(0, 5):
            await js.publish("limits", b"A")

        info = await js.account_info()
        assert info.memory == 0
        assert info.storage == 111
        assert info.streams == 1
        assert info.consumers == 0
        assert info.limits == nats.js.api.AccountLimits(
            max_memory=67108864,  # 64MB
            max_storage=33554432,  # 32MB
            max_streams=10,
            max_consumers=20,
            max_ack_pending=100,
            memory_max_stream_bytes=2048,
            storage_max_stream_bytes=4096,
            max_bytes_required=True,
        )
        assert info.api.total == 4
        assert info.api.errors == 2
        # info.api.level is server-version-dependent; not checked here
        assert info.domain == "test-domain"
        assert info.tiers is None

        # Messages are limited.
        js = nc.jetstream(domain="test-domain")
        si = await js.stream_info("limits")
        assert si.state.messages == 3

        # Check unmarshalling response with Tiers:
        blob = """{
        "type": "io.nats.jetstream.api.v1.account_info_response",
        "memory": 0,
        "storage": 6829550,
        "streams": 1,
        "consumers": 0,
        "limits": {
                "max_memory": 0,
                "max_storage": 0,
                "max_streams": 0,
                "max_consumers": 0,
                "max_ack_pending": 0,
                "memory_max_stream_bytes": 0,
                "storage_max_stream_bytes": 0,
                "max_bytes_required": false
        },
        "domain": "ngs",
        "api": {
                "total": 6,
                "errors": 0
        },
        "tiers": {
                "R1": {
                        "memory": 0,
                        "storage": 6829550,
                        "streams": 1,
                        "consumers": 0,
                        "limits": {
                                "max_memory": 0,
                                "max_storage": 2000000000000,
                                "max_streams": 100,
                                "max_consumers": 1000,
                                "max_ack_pending": -1,
                                "memory_max_stream_bytes": -1,
                                "storage_max_stream_bytes": -1,
                                "max_bytes_required": true
                        }
                },
                "R3": {
                        "memory": 0,
                        "storage": 0,
                        "streams": 0,
                        "consumers": 0,
                        "limits": {
                                "max_memory": 0,
                                "max_storage": 500000000000,
                                "max_streams": 25,
                                "max_consumers": 250,
                                "max_ack_pending": -1,
                                "memory_max_stream_bytes": -1,
                                "storage_max_stream_bytes": -1,
                                "max_bytes_required": true
                        }
                }
        }}
        """

        expected = nats.js.api.AccountInfo(
            memory=0,
            storage=6829550,
            streams=1,
            consumers=0,
            limits=nats.js.api.AccountLimits(
                max_memory=0,
                max_storage=0,
                max_streams=0,
                max_consumers=0,
                max_ack_pending=0,
                memory_max_stream_bytes=0,
                storage_max_stream_bytes=0,
                max_bytes_required=False,
            ),
            api=nats.js.api.APIStats(total=6, errors=0),
            domain="ngs",
            tiers={
                "R1": nats.js.api.Tier(
                    memory=0,
                    storage=6829550,
                    streams=1,
                    consumers=0,
                    limits=nats.js.api.AccountLimits(
                        max_memory=0,
                        max_storage=2000000000000,
                        max_streams=100,
                        max_consumers=1000,
                        max_ack_pending=-1,
                        memory_max_stream_bytes=-1,
                        storage_max_stream_bytes=-1,
                        max_bytes_required=True,
                    ),
                ),
                "R3": nats.js.api.Tier(
                    memory=0,
                    storage=0,
                    streams=0,
                    consumers=0,
                    limits=nats.js.api.AccountLimits(
                        max_memory=0,
                        max_storage=500000000000,
                        max_streams=25,
                        max_consumers=250,
                        max_ack_pending=-1,
                        memory_max_stream_bytes=-1,
                        storage_max_stream_bytes=-1,
                        max_bytes_required=True,
                    ),
                ),
            },
        )
        info = nats.js.api.AccountInfo.from_response(json.loads(blob))
        assert expected == info
        await nc.close()


class ClusterInfoTest(unittest.TestCase):
    def test_cluster_info_from_response_with_leader_since(self):
        blob = """{
        "name": "test-cluster",
        "leader": "node-1",
        "replicas": [
            {"name": "node-2", "current": true, "active": 0, "lag": 0},
            {"name": "node-3", "current": true, "active": 0, "lag": 0}
        ],
        "raft_group": "test-raft-group",
        "leader_since": "2025-10-30T21:53:04.123456789Z",
        "traffic_acc": "all"
        }"""
        info = nats.js.api.ClusterInfo.from_response(json.loads(blob))
        assert info.name == "test-cluster"
        assert info.leader == "node-1"
        assert info.raft_group == "test-raft-group"
        assert info.traffic_acc == "all"
        assert info.leader_since == datetime.datetime(
            2025,
            10,
            30,
            21,
            53,
            4,
            123456,
            tzinfo=datetime.timezone.utc,
        )
        assert len(info.replicas) == 2
        assert info.replicas[0].name == "node-2"

    def test_cluster_info_from_response_without_leader_since(self):
        blob = """{
        "name": "test-cluster",
        "leader": "node-1",
        "replicas": []
        }"""
        info = nats.js.api.ClusterInfo.from_response(json.loads(blob))
        assert info.leader_since is None
        assert info.raft_group is None
        assert info.traffic_acc is None


class ScheduleHeadersTest(unittest.TestCase):
    """Unit tests for ADR-51 message schedule header constants."""

    def test_schedule_header_values(self):
        assert nats.js.api.Header.SCHEDULE == "Nats-Schedule"
        assert nats.js.api.Header.SCHEDULE_TARGET == "Nats-Schedule-Target"
        assert nats.js.api.Header.SCHEDULE_SOURCE == "Nats-Schedule-Source"
        assert nats.js.api.Header.SCHEDULE_TTL == "Nats-Schedule-TTL"
        assert nats.js.api.Header.SCHEDULE_TIME_ZONE == "Nats-Schedule-Time-Zone"
        assert nats.js.api.Header.SCHEDULE_ROLLUP == "Nats-Schedule-Rollup"
        assert nats.js.api.Header.SCHEDULER == "Nats-Scheduler"
        assert nats.js.api.Header.SCHEDULE_NEXT == "Nats-Schedule-Next"

    def test_schedule_preset_constants(self):
        assert nats.js.api.SCHEDULE_YEARLY == "@yearly"
        assert nats.js.api.SCHEDULE_MONTHLY == "@monthly"
        assert nats.js.api.SCHEDULE_WEEKLY == "@weekly"
        assert nats.js.api.SCHEDULE_DAILY == "@daily"
        assert nats.js.api.SCHEDULE_HOURLY == "@hourly"


class DatetimeFieldsTest(unittest.TestCase):
    """Unit tests for datetime serialization/deserialization across API dataclasses."""

    def test_stream_source_from_response_with_opt_start_time(self):
        blob = """{
        "name": "source-stream",
        "opt_start_seq": 10,
        "opt_start_time": "2024-02-19T19:20:50.520000Z"
        }"""
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        assert src.name == "source-stream"
        assert src.opt_start_seq == 10
        assert src.opt_start_time == datetime.datetime(
            2024,
            2,
            19,
            19,
            20,
            50,
            520000,
            tzinfo=datetime.timezone.utc,
        )

    def test_stream_source_from_response_without_opt_start_time(self):
        blob = '{"name": "source-stream"}'
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        assert src.opt_start_time is None

    def test_stream_source_as_dict_with_opt_start_time(self):
        src = nats.js.api.StreamSource(
            name="source-stream",
            opt_start_time=datetime.datetime(2024, 2, 19, 19, 20, 50, tzinfo=datetime.timezone.utc),
        )
        d = src.as_dict()
        assert d["opt_start_time"] == "2024-02-19T19:20:50Z"

    def test_stream_source_as_dict_without_opt_start_time(self):
        src = nats.js.api.StreamSource(name="source-stream")
        d = src.as_dict()
        assert "opt_start_time" not in d

    def test_stream_source_as_dict_naive_datetime_assumes_utc(self):
        src = nats.js.api.StreamSource(
            name="source-stream",
            opt_start_time=datetime.datetime(2024, 1, 1),
        )
        d = src.as_dict()
        assert d["opt_start_time"] == "2024-01-01T00:00:00Z"

    def test_consumer_config_from_response_with_opt_start_time(self):
        blob = """{
        "deliver_policy": "by_start_time",
        "opt_start_time": "2024-02-19T19:20:50.520000Z",
        "ack_policy": "explicit"
        }"""
        cfg = nats.js.api.ConsumerConfig.from_response(json.loads(blob))
        assert cfg.opt_start_time == datetime.datetime(
            2024,
            2,
            19,
            19,
            20,
            50,
            520000,
            tzinfo=datetime.timezone.utc,
        )

    def test_consumer_config_as_dict_with_opt_start_time(self):
        cfg = nats.js.api.ConsumerConfig(
            deliver_policy=nats.js.api.DeliverPolicy.BY_START_TIME,
            opt_start_time=datetime.datetime(2024, 2, 19, 19, 20, 50, tzinfo=datetime.timezone.utc),
        )
        d = cfg.as_dict()
        assert d["opt_start_time"] == "2024-02-19T19:20:50Z"

    def test_consumer_config_from_response_without_opt_start_time(self):
        blob = '{"ack_policy": "explicit"}'
        cfg = nats.js.api.ConsumerConfig.from_response(json.loads(blob))
        assert cfg.opt_start_time is None

    def test_sequence_info_from_response_with_last_active(self):
        blob = """{
        "consumer_seq": 5,
        "stream_seq": 10,
        "last_active": "2024-06-01T12:30:00.000000Z"
        }"""
        si = nats.js.api.SequenceInfo.from_response(json.loads(blob))
        assert si.last_active == datetime.datetime(
            2024,
            6,
            1,
            12,
            30,
            0,
            tzinfo=datetime.timezone.utc,
        )

    def test_sequence_info_from_response_without_last_active(self):
        blob = '{"consumer_seq": 1, "stream_seq": 2}'
        si = nats.js.api.SequenceInfo.from_response(json.loads(blob))
        assert si.last_active is None

    def test_sequence_info_as_dict_with_last_active(self):
        si = nats.js.api.SequenceInfo(
            consumer_seq=1,
            stream_seq=2,
            last_active=datetime.datetime(2024, 6, 1, 12, 30, 0, tzinfo=datetime.timezone.utc),
        )
        d = si.as_dict()
        assert d["last_active"] == "2024-06-01T12:30:00Z"

    def test_consumer_info_from_response_with_created(self):
        blob = """{
        "name": "test-consumer",
        "stream_name": "test-stream",
        "config": {"ack_policy": "explicit"},
        "created": "2024-06-01T12:00:00.123456789Z",
        "delivered": {"consumer_seq": 0, "stream_seq": 0},
        "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        }"""
        ci = nats.js.api.ConsumerInfo.from_response(json.loads(blob))
        assert ci.created == datetime.datetime(
            2024,
            6,
            1,
            12,
            0,
            0,
            123456,
            tzinfo=datetime.timezone.utc,
        )

    def test_consumer_info_from_response_with_created_no_fractional(self):
        blob = """{
        "name": "test-consumer",
        "stream_name": "test-stream",
        "config": {"ack_policy": "explicit"},
        "created": "2024-06-01T12:00:00Z",
        "delivered": {"consumer_seq": 0, "stream_seq": 0},
        "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        }"""
        ci = nats.js.api.ConsumerInfo.from_response(json.loads(blob))
        assert ci.created == datetime.datetime(
            2024,
            6,
            1,
            12,
            0,
            0,
            0,
            tzinfo=datetime.timezone.utc,
        )

    def test_consumer_info_from_response_with_created_short_fractional(self):
        blob = """{
        "name": "test-consumer",
        "stream_name": "test-stream",
        "config": {"ack_policy": "explicit"},
        "created": "2025-12-15T16:55:37.20373Z",
        "delivered": {"consumer_seq": 0, "stream_seq": 0},
        "ack_floor": {"consumer_seq": 0, "stream_seq": 0}
        }"""
        ci = nats.js.api.ConsumerInfo.from_response(json.loads(blob))
        assert ci.created == datetime.datetime(
            2025,
            12,
            15,
            16,
            55,
            37,
            203730,
            tzinfo=datetime.timezone.utc,
        )

    def test_consumer_info_as_dict_created(self):
        ci = nats.js.api.ConsumerInfo(
            name="test-consumer",
            stream_name="test-stream",
            config=nats.js.api.ConsumerConfig(),
            created=datetime.datetime(2024, 6, 1, 12, 0, 0, tzinfo=datetime.timezone.utc),
        )
        d = ci.as_dict()
        assert d["created"] == "2024-06-01T12:00:00Z"

    def test_opt_start_time_nanosecond_precision_truncated(self):
        blob = '{"name": "s", "opt_start_time": "2024-02-19T19:20:50.123456789Z"}'
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        # Nanoseconds truncated to microseconds
        assert src.opt_start_time == datetime.datetime(
            2024,
            2,
            19,
            19,
            20,
            50,
            123456,
            tzinfo=datetime.timezone.utc,
        )

    def test_opt_start_time_non_utc_timezone_preserved_on_parse(self):
        # +05:30 offset
        blob = '{"name": "s", "opt_start_time": "2024-02-19T19:20:50.000000+05:30"}'
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        # Should be converted to UTC
        assert src.opt_start_time == datetime.datetime(
            2024,
            2,
            19,
            13,
            50,
            50,
            tzinfo=datetime.timezone.utc,
        )


class StreamConsumerSourceTest(unittest.TestCase):
    """Unit tests for ADR-60 sourcing-consumer config on StreamSource."""

    def test_stream_source_as_dict_with_consumer(self):
        src = nats.js.api.StreamSource(
            name="source-stream",
            consumer=nats.js.api.StreamConsumerSource(
                name="durable-consumer",
                deliver_subject="deliver.subj",
            ),
        )
        d = src.as_dict()
        assert d["name"] == "source-stream"
        assert d["consumer"] == {
            "name": "durable-consumer",
            "deliver_subject": "deliver.subj",
        }

    def test_stream_source_as_dict_without_consumer(self):
        src = nats.js.api.StreamSource(name="source-stream")
        d = src.as_dict()
        assert "consumer" not in d

    def test_stream_source_from_response_with_consumer(self):
        blob = """{
        "name": "source-stream",
        "consumer": {"name": "durable-consumer", "deliver_subject": "deliver.subj"}
        }"""
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        assert src.name == "source-stream"
        assert isinstance(src.consumer, nats.js.api.StreamConsumerSource)
        assert src.consumer.name == "durable-consumer"
        assert src.consumer.deliver_subject == "deliver.subj"

    def test_stream_source_from_response_without_consumer(self):
        blob = '{"name": "source-stream"}'
        src = nats.js.api.StreamSource.from_response(json.loads(blob))
        assert src.consumer is None

    def test_stream_source_consumer_round_trip(self):
        original = nats.js.api.StreamSource(
            name="source-stream",
            consumer=nats.js.api.StreamConsumerSource(
                name="durable-consumer",
                deliver_subject="deliver.subj",
            ),
        )
        round_tripped = nats.js.api.StreamSource.from_response(json.loads(json.dumps(original.as_dict())))
        assert round_tripped.name == original.name
        assert round_tripped.consumer == original.consumer


class StreamConsumerSourceServerTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_source_from_workqueue_with_consumer(self):
        """Source from a workqueue stream through a pre-created flow-control consumer (ADR-60)."""
        nc = NATS()
        await nc.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 14:
            pytest.skip("stream source consumer requires nats-server v2.14.0 or later")

        js = nc.jetstream()
        await js.add_stream(name="UP", subjects=["up"], retention=nats.js.api.RetentionPolicy.WORK_QUEUE)
        await js.add_consumer(
            "UP",
            nats.js.api.ConsumerConfig(
                durable_name="C",
                deliver_subject="deliver.up",
                ack_policy=nats.js.api.AckPolicy.FLOW_CONTROL,
            ),
        )
        cinfo = await js.consumer_info("UP", "C")
        assert cinfo.config.ack_policy == nats.js.api.AckPolicy.FLOW_CONTROL

        info = await js.add_stream(
            name="DOWN",
            sources=[
                nats.js.api.StreamSource(
                    name="UP",
                    consumer=nats.js.api.StreamConsumerSource(name="C", deliver_subject="deliver.up"),
                )
            ],
        )
        consumer = info.config.sources[0].consumer
        assert isinstance(consumer, nats.js.api.StreamConsumerSource)
        assert consumer.name == "C"
        assert consumer.deliver_subject == "deliver.up"

        for i in range(3):
            await js.publish("up", f"msg-{i}".encode())

        for _ in range(50):
            down_info = await js.stream_info("DOWN")
            if down_info.state.messages == 3:
                break
            await asyncio.sleep(0.1)
        assert down_info.state.messages == 3
        assert down_info.sources[0].error is None

        await nc.close()


class PubAckBatchTest(unittest.TestCase):
    """Unit tests for ADR-50 atomic batch publish fields on PubAck."""

    def test_pub_ack_from_response_with_batch_fields(self):
        resp = {
            "stream": "TEST",
            "seq": 42,
            "batch": "batch-xyz",
            "count": 7,
        }
        ack = nats.js.api.PubAck.from_response(resp)
        assert ack.stream == "TEST"
        assert ack.seq == 42
        assert ack.batch_id == "batch-xyz"
        assert ack.batch_size == 7

    def test_pub_ack_from_response_without_batch_fields(self):
        resp = {"stream": "TEST", "seq": 1}
        ack = nats.js.api.PubAck.from_response(resp)
        assert ack.batch_id is None
        assert ack.batch_size is None

    def test_pub_ack_as_dict_maps_batch_fields(self):
        ack = nats.js.api.PubAck(
            stream="TEST",
            seq=42,
            batch_id="batch-xyz",
            batch_size=7,
        )
        d = ack.as_dict()
        assert d["batch"] == "batch-xyz"
        assert d["count"] == 7
        assert "batch_id" not in d
        assert "batch_size" not in d
        assert nats.js.api.PubAck.from_response(d) == ack

    def test_pub_ack_as_dict_omits_unset_batch_fields(self):
        d = nats.js.api.PubAck(stream="TEST", seq=1).as_dict()
        assert "batch" not in d
        assert "count" not in d


class CounterStreamTest(unittest.TestCase):
    """Unit tests for ADR-49 counter stream wire support."""

    def test_stream_config_as_dict_includes_allow_msg_counter(self):
        config = nats.js.api.StreamConfig(name="c", subjects=["c"], allow_msg_counter=True)
        d = config.as_dict()
        assert d["allow_msg_counter"] is True

    def test_stream_config_as_dict_omits_allow_msg_counter_when_unset(self):
        config = nats.js.api.StreamConfig(name="c", subjects=["c"])
        d = config.as_dict()
        assert "allow_msg_counter" not in d

    def test_stream_config_from_response_with_allow_msg_counter(self):
        config = nats.js.api.StreamConfig.from_response({"name": "c", "subjects": ["c"], "allow_msg_counter": True})
        assert config.allow_msg_counter is True

    def test_pub_ack_from_response_with_val(self):
        val = "18446744073709551616"
        pub_ack = nats.js.api.PubAck.from_response({"stream": "c", "seq": 1, "val": val})
        assert pub_ack.val == val

    def test_pub_ack_from_response_without_val(self):
        pub_ack = nats.js.api.PubAck.from_response({"stream": "c", "seq": 1})
        assert pub_ack.val is None


class V210FeaturesTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_subject_transforms(self):
        nc = await nats.connect()

        # Setup stream that will add a prefix 'transformed.' to each
        # one of the messages.
        js = nc.jetstream()
        await js.add_stream(
            name="TRANSFORMS",
            subjects=["test", "foo"],
            subject_transform=nats.js.api.SubjectTransform(src=">", dest="transformed.>"),
        )
        for i in range(0, 10):
            await js.publish("test", f"{i}".encode())

        # Creating a filtered consumer will be successful but will not be able to match
        # so num_pending would remain at zeroes.
        psub = await js.pull_subscribe("test")
        cinfo = await psub.consumer_info()
        assert cinfo.num_pending == 0

        with pytest.raises(asyncio.TimeoutError):
            await psub.fetch(1, timeout=0.5)

        with pytest.raises(NotFoundError):
            # Transformed subject matches but lookup will fail.
            await js.pull_subscribe("transformed.>")

        # Create filtered consumer that matches the transformed subject,
        # need to use stream explicitly to bind to the stream.
        psub = await js.pull_subscribe("transformed.test", stream="TRANSFORMS")
        cinfo = await psub.consumer_info()
        assert cinfo.num_pending == 10
        msgs = await psub.fetch(10, timeout=1)
        assert len(msgs) == 10
        assert msgs[0].subject == "transformed.test"
        assert msgs[0].data == b"0"
        assert msgs[5].subject == "transformed.test"
        assert msgs[5].data == b"5"

        # Create stream that fetches from the original stream that
        # already has the transformed subjects.
        transformed_source = nats.js.api.StreamSource(
            name="TRANSFORMS",
            # The source filters cannot overlap.
            subject_transforms=[
                nats.js.api.SubjectTransform(src="transformed.>", dest="fromtest.transformed.>"),
                nats.js.api.SubjectTransform(src="foo.>", dest="fromtest.foo.>"),
            ],
        )
        await js.add_stream(
            name="SOURCING",
            sources=[transformed_source],
        )
        config = nats.js.api.ConsumerConfig(durable_name="b")
        await js.add_consumer(stream="SOURCING", config=config)
        psub = await js.pull_subscribe_bind(consumer="b", stream="SOURCING")

        # Need a small pause to let the source fetch the messages
        # so that num pending increases.
        await asyncio.sleep(1)
        cinfo = await psub.consumer_info()
        assert cinfo.num_pending == 10
        msgs = await psub.fetch(10, timeout=1)
        assert len(msgs) == 10
        assert msgs[0].subject == "fromtest.transformed.test"
        assert msgs[0].data == b"0"
        assert msgs[5].subject == "fromtest.transformed.test"
        assert msgs[5].data == b"5"

        # Source is overlapping so should fail.
        transformed_source = nats.js.api.StreamSource(
            name="TRANSFORMS2",
            subject_transforms=[
                nats.js.api.SubjectTransform(src=">", dest="fromtest.transformed.>"),
                nats.js.api.SubjectTransform(src=">", dest="fromtest.foo.>"),
            ],
        )
        with pytest.raises(BadRequestError) as err:
            await js.add_stream(
                name="SOURCING",
                sources=[transformed_source],
            )
        assert err.value.err_code == 10147

        await nc.close()

    @async_test
    async def test_stream_compression(self):
        nc = await nats.connect()

        js = nc.jetstream()
        await js.add_stream(
            name="COMPRESSION",
            subjects=["test", "foo"],
            compression="s2",
        )
        sinfo = await js.stream_info("COMPRESSION")
        assert sinfo.config.compression == nats.js.api.StoreCompression.S2

        with pytest.raises(ValueError) as err:
            await js.add_stream(
                name="COMPRESSION",
                subjects=["test", "foo"],
                compression="s3",
            )
        assert str(err.value) == "nats: invalid store compression type: s3"

        # An empty string means not setting compression, but to be explicit
        # can also use
        js = nc.jetstream()
        await js.add_stream(
            name="NONE",
            subjects=["bar"],
            compression="none",
        )
        sinfo = await js.stream_info("NONE")
        assert sinfo.config.compression == nats.js.api.StoreCompression.NONE

        # By default it should be using 'none' as the configured compression value.
        js = nc.jetstream()
        await js.add_stream(
            name="NONE2",
            subjects=["quux"],
        )
        sinfo = await js.stream_info("NONE2")
        assert sinfo.config.compression == nats.js.api.StoreCompression.NONE
        await nc.close()

    @async_test
    async def test_stream_consumer_metadata(self):
        nc = await nats.connect()

        js = nc.jetstream()
        await js.add_stream(
            name="META",
            subjects=["test", "foo"],
            metadata={"foo": "bar"},
        )
        sinfo = await js.stream_info("META")
        assert sinfo.config.metadata["foo"] == "bar"

        with pytest.raises(ValueError) as err:
            await js.add_stream(
                name="META2",
                subjects=["test", "foo"],
                metadata=["hello", "world"],
            )
        assert str(err.value) == "nats: invalid metadata format"

        await js.add_consumer(
            "META",
            config=nats.js.api.ConsumerConfig(durable_name="b", metadata={"hello": "world"}),
        )
        cinfo = await js.consumer_info("META", "b")
        assert cinfo.config.metadata["hello"] == "world"

        await nc.close()

    @async_test
    async def test_stream_allow_msg_schedules(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 12:
            pytest.skip("allow_msg_schedules requires nats-server v2.12.0 or later")

        js = nc.jetstream()
        await js.add_stream(
            name="SCHEDULES",
            subjects=["test"],
            allow_msg_schedules=True,
        )
        sinfo = await js.stream_info("SCHEDULES")
        assert sinfo.config.allow_msg_schedules is True

        # Test that it can be set to False
        await js.add_stream(
            name="NOSCHEDULES",
            subjects=["foo"],
            allow_msg_schedules=False,
        )
        sinfo = await js.stream_info("NOSCHEDULES")
        assert sinfo.config.allow_msg_schedules is not True

        # Test that it defaults to falsy when not set
        await js.add_stream(
            name="DEFAULT",
            subjects=["bar"],
        )
        sinfo = await js.stream_info("DEFAULT")
        assert sinfo.config.allow_msg_schedules is not True

        await nc.close()

    @async_test
    async def test_stream_allow_atomic(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 12:
            pytest.skip("allow_atomic requires nats-server v2.12.0 or later")

        js = nc.jetstream()
        await js.add_stream(
            name="ATOMIC",
            subjects=["test"],
            allow_atomic=True,
        )
        sinfo = await js.stream_info("ATOMIC")
        assert sinfo.config.allow_atomic is True

        # Test that it can be set to False
        await js.add_stream(
            name="NOATOMIC",
            subjects=["foo"],
            allow_atomic=False,
        )
        sinfo = await js.stream_info("NOATOMIC")
        assert sinfo.config.allow_atomic is not True

        # Test that it defaults to falsy when not set
        await js.add_stream(
            name="DEFAULT2",
            subjects=["baz"],
        )
        sinfo = await js.stream_info("DEFAULT2")
        assert sinfo.config.allow_atomic is not True

        await nc.close()

    @async_test
    async def test_stream_mirror_removal(self):
        """Test that mirror configuration can be removed from a stream (mirror promotion)."""
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 12:
            pytest.skip("mirror removal requires nats-server v2.12.0 or later")

        js = nc.jetstream()

        # Create source stream
        await js.add_stream(
            name="SOURCE",
            subjects=["source.>"],
        )

        # Publish some messages to source
        for i in range(5):
            await js.publish(f"source.{i}", f"message-{i}".encode())

        # Create mirror stream
        mirror_config = nats.js.api.StreamSource(name="SOURCE")
        await js.add_stream(
            name="MIRROR",
            mirror=mirror_config,
        )

        # Wait a bit for mirroring to sync
        await asyncio.sleep(0.5)

        # Verify mirror has messages
        sinfo = await js.stream_info("MIRROR")
        assert sinfo.state.messages == 5
        assert sinfo.config.mirror is not None
        assert sinfo.config.mirror.name == "SOURCE"

        # Now promote the mirror by removing mirror configuration
        # Get current config
        current_config = sinfo.config

        # Update stream with mirror=None to remove mirror configuration
        updated_config = current_config.evolve(mirror=None)
        sinfo = await js.update_stream(config=updated_config)

        # Verify mirror configuration is removed
        assert sinfo.config.mirror is None
        # Messages should still be present
        assert sinfo.state.messages == 5

        await nc.close()

    @async_test
    async def test_stream_source_opt_start_time(self):
        nc = await nats.connect()
        js = nc.jetstream()

        # Create source stream and publish messages with a pause in between.
        await js.add_stream(name="SOURCE_TIME", subjects=["src.>"])
        await js.publish("src.1", b"before")
        await js.publish("src.2", b"before")

        # Record a midpoint time, then publish more.
        await asyncio.sleep(0.1)
        midpoint = datetime.datetime.now(datetime.timezone.utc)
        await asyncio.sleep(0.1)

        await js.publish("src.3", b"after")
        await js.publish("src.4", b"after")

        # Create a sourced stream that only replicates from midpoint onward.
        source = nats.js.api.StreamSource(
            name="SOURCE_TIME",
            opt_start_time=midpoint,
        )
        await js.add_stream(name="DEST_TIME", sources=[source])

        # Wait for sourcing to sync.
        await asyncio.sleep(1)

        sinfo = await js.stream_info("DEST_TIME")
        # Should only have the messages published after midpoint.
        assert sinfo.state.messages == 2

        # Verify the source config round-tripped through the server.
        assert sinfo.config.sources is not None
        assert len(sinfo.config.sources) == 1
        assert sinfo.config.sources[0].name == "SOURCE_TIME"
        assert isinstance(sinfo.config.sources[0].opt_start_time, datetime.datetime)

        await nc.close()

    @async_test
    async def test_stream_persist_mode(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 12:
            pytest.skip("persist_mode requires nats-server v2.12.0 or later")

        js = nc.jetstream()

        # Test setting async consistency model on R1 stream
        await js.add_stream(
            name="ASYNC",
            subjects=["test"],
            num_replicas=1,
            persist_mode=nats.js.api.PersistMode.ASYNC,
        )
        sinfo = await js.stream_info("ASYNC")
        assert sinfo.config.persist_mode == nats.js.api.PersistMode.ASYNC

        # Test that default consistency model works
        await js.add_stream(
            name="DEFAULT_CONSISTENCY",
            subjects=["foo"],
            num_replicas=1,
            persist_mode=nats.js.api.PersistMode.DEFAULT,
        )
        sinfo = await js.stream_info("DEFAULT_CONSISTENCY")
        # Server doesn't store default value, so it may be None
        assert sinfo.config.persist_mode in [None, nats.js.api.PersistMode.DEFAULT]

        # Test that it defaults to None when not set
        await js.add_stream(
            name="UNSET_CONSISTENCY",
            subjects=["bar"],
            num_replicas=1,
        )
        sinfo = await js.stream_info("UNSET_CONSISTENCY")
        assert sinfo.config.persist_mode in [None, nats.js.api.PersistMode.DEFAULT]

        await nc.close()

    @async_test
    async def test_fetch_pull_subscribe_bind(self):
        nc = NATS()
        await nc.connect()

        js = nc.jetstream()

        stream_name = "TESTFETCH"
        await js.add_stream(name=stream_name, subjects=["foo", "bar"])

        for i in range(0, 5):
            await js.publish("foo", b"A")

        # Fetch with multiple filters on an ephemeral consumer.
        cinfo = await js.add_consumer(
            stream_name,
            filter_subjects=["foo", "bar"],
            inactive_threshold=300.0,
        )

        # Using named arguments.
        psub = await js.pull_subscribe_bind(stream=stream_name, consumer=cinfo.name)
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.ack()

        # Backwards compatible way.
        psub = await js.pull_subscribe_bind(cinfo.name, stream_name)
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.ack()

        # Using durable argument to refer to ephemeral is ok for backwards compatibility.
        psub = await js.pull_subscribe_bind(durable=cinfo.name, stream=stream_name)
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.ack()

        # stream, consumer name order
        psub = await js.pull_subscribe_bind(stream=stream_name, durable=cinfo.name)
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.ack()

        assert msg.metadata.num_pending == 1

        # name can also be used to refer to the consumer name
        psub = await js.pull_subscribe_bind(stream=stream_name, name=cinfo.name)
        msgs = await psub.fetch(1)
        msg = msgs[0]
        await msg.ack()

        # no pending messages
        assert msg.metadata.num_pending == 0

        with pytest.raises(ValueError) as err:
            await js.pull_subscribe_bind(durable=cinfo.name)
        assert str(err.value) == "nats: stream name is required"

        with pytest.raises(ValueError) as err:
            await js.pull_subscribe_bind(cinfo.name)
        assert str(err.value) == "nats: stream name is required"

        await nc.close()

    @async_test
    async def test_stream_consumer_limits(self):
        nc = await nats.connect()

        version = nc.connected_server_version
        if version.major < 2 or (version.major == 2 and version.minor < 10):
            await nc.close()
            raise unittest.SkipTest("consumer_limits requires nats-server >= 2.10.0")

        js = nc.jetstream()

        # Create a stream with consumer_limits
        consumer_limits = nats.js.api.StreamConsumerLimits(
            inactive_threshold=3600.0,  # 1 hour in seconds
            max_ack_pending=1000,
        )

        await js.add_stream(
            name="CONSUMERLIMITS",
            subjects=["consumerlimits.test"],
            consumer_limits=consumer_limits,
        )

        # Verify stream info returns the consumer_limits
        sinfo = await js.stream_info("CONSUMERLIMITS")
        assert sinfo.config.consumer_limits is not None
        assert sinfo.config.consumer_limits.inactive_threshold == 3600.0
        assert sinfo.config.consumer_limits.max_ack_pending == 1000

        # Create a consumer and verify it respects the limits
        # When consumer doesn't specify max_ack_pending, it should use stream's limit
        await js.add_consumer(
            "CONSUMERLIMITS",
            config=nats.js.api.ConsumerConfig(
                durable_name="consumer1",
            ),
        )

        cinfo = await js.consumer_info("CONSUMERLIMITS", "consumer1")
        # The consumer should have inherited the stream's consumer limits
        assert cinfo.config.max_ack_pending == 1000

        # Test with only max_ack_pending set
        await js.add_stream(
            name="MAXACKONLY",
            subjects=["consumerlimits.maxack"],
            consumer_limits=nats.js.api.StreamConsumerLimits(max_ack_pending=500),
        )
        sinfo = await js.stream_info("MAXACKONLY")
        assert sinfo.config.consumer_limits.max_ack_pending == 500
        assert sinfo.config.consumer_limits.inactive_threshold is None

        # Test with only inactive_threshold set
        await js.add_stream(
            name="INACTIVETHRESHOLDONLY",
            subjects=["consumerlimits.inactive"],
            consumer_limits=nats.js.api.StreamConsumerLimits(inactive_threshold=7200.0),
        )
        sinfo = await js.stream_info("INACTIVETHRESHOLDONLY")
        assert sinfo.config.consumer_limits.inactive_threshold == 7200.0
        assert sinfo.config.consumer_limits.max_ack_pending is None

        await nc.close()

    @async_test
    async def test_stream_first_seq(self):
        nc = await nats.connect()

        js = nc.jetstream()

        # Create a stream with first_seq set to 1000
        await js.add_stream(
            name="FIRSTSEQ",
            subjects=["test"],
            first_seq=1000,
        )

        # Publish some messages
        ack1 = await js.publish("test", b"message 1")
        assert ack1.seq == 1000

        ack2 = await js.publish("test", b"message 2")
        assert ack2.seq == 1001

        ack3 = await js.publish("test", b"message 3")
        assert ack3.seq == 1002

        # Verify stream info shows the correct first_seq in state
        sinfo = await js.stream_info("FIRSTSEQ")
        assert sinfo.state.first_seq == 1000
        assert sinfo.state.last_seq == 1002
        assert sinfo.state.messages == 3

        # Verify the config has first_seq set
        assert sinfo.config.first_seq == 1000

        # Test retrieving messages by sequence (reverse order to verify seeking)
        msg = await js.get_msg("FIRSTSEQ", seq=1001)
        assert msg.seq == 1001
        assert msg.data == b"message 2"

        msg = await js.get_msg("FIRSTSEQ", seq=1000)
        assert msg.seq == 1000
        assert msg.data == b"message 1"

        await nc.close()


class BadStreamNamesTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_add_stream_invalid_names(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()

        invalid_names = [
            "stream name with spaces",
            "stream.name.with.dots",
            "stream*name*with*asterisks",
            "stream>name>with>greaterthans",
            "stream/name/with/forwardslashes",
            "stream\\name\\with\\backslashes",
            "stream\nname\nwith\nnewlines",
            "stream\tname\twith\ttabs",
        ]

        for name in invalid_names:
            with pytest.raises(ValueError, match="nats: invalid stream name"):
                await js.add_stream(name=name)

        await nc.close()

    @async_test
    async def test_stream_methods_reject_invalid_names(self):
        # Regression for #305: stream_info() on an invalid name used to time
        # out instead of surfacing a clear validation error.
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()

        bad = "stream.with.dots"
        for op in (
            js.stream_info(bad),
            js.update_stream(name=bad),
            js.delete_stream(bad),
            js.purge_stream(bad),
            js.get_msg(bad, seq=1),
            js.delete_msg(bad, 1),
            js.consumers_info(bad),
        ):
            with pytest.raises(ValueError, match="nats: invalid stream name"):
                await op

        await nc.close()

    @async_test
    async def test_consumer_methods_reject_invalid_names(self):
        nc = NATS()
        await nc.connect()
        js = nc.jetstream()

        await js.add_stream(name="OK", subjects=["ok"])

        with pytest.raises(ValueError, match="nats: invalid consumer name"):
            await js.consumer_info("OK", "bad.consumer")

        with pytest.raises(ValueError, match="nats: invalid consumer name"):
            await js.delete_consumer("OK", "bad.consumer")

        with pytest.raises(ValueError, match="nats: invalid consumer name"):
            await js.add_consumer("OK", name="bad.consumer")

        with pytest.raises(ValueError, match="nats: invalid consumer name"):
            await js.add_consumer("OK", durable_name="bad.durable")

        await js.delete_stream("OK")
        await nc.close()

    @async_test
    async def test_object_watch_updates_only(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc = await nats.connect(error_cb=error_handler)
        js = nc.jetstream()

        obs = await js.create_object_store(
            "TEST_FILES",
            config=nats.js.api.ObjectStoreConfig(
                description="updates_only_test",
            ),
        )

        # Put some initial objects
        await obs.put("A", b"A")
        await obs.put("B", b"B")
        await obs.put("C", b"C")

        # Start watching with updates_only=True
        watcher = await obs.watch(updates_only=True)

        # Since updates_only=True, we should not receive any initial state
        # and no None marker since there are existing objects
        with pytest.raises(asyncio.TimeoutError):
            await watcher.updates(timeout=1)

        # New updates should be received
        await obs.put("D", b"D")
        e = await watcher.updates()
        assert e.name == "D"
        assert e.bucket == "TEST_FILES"
        assert e.size == 1
        assert e.chunks == 1

        # Updates to existing objects should be received
        await obs.put("A", b"AA")
        e = await watcher.updates()
        assert e.name == "A"
        assert e.bucket == "TEST_FILES"
        assert e.size == 2

        # Deletes should be received
        await obs.delete("B")
        e = await watcher.updates()
        assert e.name == "B"
        assert e.deleted == True

        # Meta updates should be received
        res = await obs.get("C")
        to_update_meta = res.info.meta
        to_update_meta.description = "changed"
        await obs.update_meta("C", to_update_meta)
        e = await watcher.updates()
        assert e.name == "C"
        assert e.description == "changed"

        await nc.close()


class PriorityGroupsApiTest(unittest.TestCase):
    """Unit tests for ADR-42 priority group types."""

    def test_consumer_config_round_trip(self):
        config = nats.js.api.ConsumerConfig(
            priority_policy=nats.js.api.PriorityPolicy.PINNED,
            priority_groups=["A", "B"],
            priority_timeout=30,
        )
        d = config.as_dict()
        assert d["priority_policy"] == "pinned_client"
        assert d["priority_groups"] == ["A", "B"]
        assert d["priority_timeout"] == 30_000_000_000
        parsed = nats.js.api.ConsumerConfig.from_response(json.loads(json.dumps(d)))
        assert parsed.priority_policy == nats.js.api.PriorityPolicy.PINNED
        assert parsed.priority_groups == ["A", "B"]
        assert parsed.priority_timeout == 30

    def test_consumer_config_omits_unset_priority_fields(self):
        d = nats.js.api.ConsumerConfig().as_dict()
        assert "priority_policy" not in d
        assert "priority_groups" not in d
        assert "priority_timeout" not in d

    def test_consumer_info_priority_groups_unpinned(self):
        # The server omits pinned_client_id and pinned_ts until a client is pinned.
        info = nats.js.api.ConsumerInfo.from_response(
            {
                "stream_name": "S",
                "name": "C",
                "created": "2026-08-29T09:00:00Z",
                "config": {"priority_policy": "pinned_client", "priority_groups": ["A"]},
                "delivered": {"consumer_seq": 0, "stream_seq": 0},
                "ack_floor": {"consumer_seq": 0, "stream_seq": 0},
                "num_ack_pending": 0,
                "num_redelivered": 0,
                "num_waiting": 0,
                "num_pending": 0,
                "priority_groups": [{"group": "A"}],
            }
        )
        assert info.priority_groups == [nats.js.api.PriorityGroupState(group="A")]

    def test_consumer_info_priority_groups_pinned(self):
        info = nats.js.api.ConsumerInfo.from_response(
            {
                "stream_name": "S",
                "name": "C",
                "created": "2026-08-29T09:00:00Z",
                "config": {"priority_policy": "pinned_client", "priority_groups": ["A"]},
                "delivered": {"consumer_seq": 0, "stream_seq": 0},
                "ack_floor": {"consumer_seq": 0, "stream_seq": 0},
                "num_ack_pending": 0,
                "num_redelivered": 0,
                "num_waiting": 0,
                "num_pending": 0,
                "priority_groups": [
                    {"group": "A", "pinned_client_id": "abc", "pinned_ts": "2026-08-29T10:00:00Z"},
                ],
            }
        )
        state = info.priority_groups[0]
        assert state.group == "A"
        assert state.pinned_client_id == "abc"
        assert state.pinned_ts == datetime.datetime(2026, 8, 29, 10, 0, tzinfo=datetime.timezone.utc)


class PriorityGroupsFeaturesTest(SingleJetStreamServerTestCase):
    @async_test
    async def test_consumer_overflow(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer group overflow requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # create stream
        await js.add_stream(
            name="PRIORITIES",
            subjects=["foo"],
        )

        # create consumer with overflow priority policy
        cinfo = await js.add_consumer(
            "PRIORITIES",
            nats.js.api.ConsumerConfig(
                priority_policy=nats.js.api.PriorityPolicy.OVERFLOW,
                priority_groups=["A"],
            ),
        )
        assert cinfo.config.priority_policy == nats.js.api.PriorityPolicy.OVERFLOW

        # 1. Below threshold - no messages delivered
        #   - publish 100 msgs
        #   - fetch 10 msgs with min_pending 110
        #   - should not get any msgs since 100<110
        psub = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        for i in range(100):
            await js.publish("foo", f"{i}".encode())
        with pytest.raises(TimeoutError):
            await psub.fetch(10, timeout=0.5, min_pending=110)
        await psub.unsubscribe()

        # 2. Above threshold - messages delivered
        #   - publish 100 more msgs
        #   - fetch 10 msgs with min_pending 110
        #   - should get 10 msgs since 200 pending >= 110
        psub = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        for i in range(100):
            await js.publish("foo", f"{i}".encode())
        msgs = await psub.fetch(10, timeout=0.5, min_pending=110)
        assert len(msgs) == 10
        for msg in msgs:  # clean up
            await msg.ack_sync()
        await psub.unsubscribe()

        # 3: MinAckPending - no unacked messages yet
        #   - fetch 10 msgs with min_ack_pending 10
        #   - should get 0 msgs since no pending acks currently
        psub = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        with pytest.raises(TimeoutError):
            await psub.fetch(10, timeout=0.5, min_ack_pending=10)
        await psub.unsubscribe()

        # 4: MinAckPending threshold met
        #   - create 10 pending acks
        #   - fetch 10 msgs with min_ack_pending 10
        #   - should get 10 msgs since 10 pending acks >=10
        # NOTE: the psub's buffer queue can get filled with extra messages which
        # leak into subsequent fetch calls, so to check unbuffered behavior we
        # use separate subs
        psub1 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        psub2 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        unacked_msgs = await psub1.fetch(10, timeout=0.5)
        msgs = await psub2.fetch(10, timeout=0.5, min_ack_pending=10)
        assert len(msgs) == 10
        for msg in unacked_msgs + msgs:  # clean up
            await msg.ack_sync()

        await nc.close()

    @async_test
    async def test_consumer_pinned(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer group pinning requires nats-server v2.11.0 or later")

        js = nc.jetstream()

        # create stream
        await js.add_stream(
            name="PRIORITIES",
            subjects=["foo"],
        )

        # create consumer with pinned priority policy
        cinfo = await js.add_consumer(
            "PRIORITIES",
            nats.js.api.ConsumerConfig(
                priority_policy=nats.js.api.PriorityPolicy.PINNED,
                priority_timeout=1.0,
                priority_groups=["A"],
            ),
        )
        assert cinfo.config.priority_policy == nats.js.api.PriorityPolicy.PINNED

        # publish messages
        for i in range(100):
            await js.publish("foo", f"{i}".encode())

        # 1. Priority group validation - invalid group
        psub = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="BAD",
        )
        with pytest.raises(nats.js.errors.APIError, match="Invalid Priority Group"):
            await psub.fetch(10, timeout=0.5)
        await psub.unsubscribe()

        # 2. Priority group validation - no group
        psub = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
        )
        with pytest.raises(nats.js.errors.APIError, match="Priority Group missing"):
            await psub.fetch(10, timeout=0.5)
        await psub.unsubscribe()

        # 3. First consumer gets pinned
        psub1 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        msgs = await psub1.fetch(10, timeout=0.5)
        assert len(msgs) == 10
        first_pin_id = msgs[0].headers.get("Nats-Pin-Id") if msgs[0].headers else None
        assert first_pin_id is not None
        # all messages should have same pin id
        for msg in msgs:
            assert msg.headers.get("Nats-Pin-Id") == first_pin_id
            await msg.ack_sync()

        # 4. Different consumer instance can't fetch while pinned
        psub2 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        with pytest.raises(TimeoutError):
            await psub2.fetch(10, timeout=0.5)

        # 5. Original consumer continues to work
        msgs = await psub1.fetch(10, timeout=0.5)
        assert len(msgs) == 10
        for msg in msgs:
            assert msg.headers.get("Nats-Pin-Id") == first_pin_id
            await msg.ack_sync()

        # 6. After TTL expires, pin ID changes
        await asyncio.sleep(1.5)  # longer than priority_timeout (1s)
        msgs = await psub1.fetch(10, timeout=0.5)
        assert len(msgs) == 10
        new_pin_id = msgs[0].headers.get("Nats-Pin-Id") if msgs[0].headers else None
        assert new_pin_id is not None
        assert new_pin_id != first_pin_id
        for msg in msgs:  # clean up
            await msg.ack_sync()

        await psub1.unsubscribe()
        await psub2.unsubscribe()
        await nc.close()

    @async_test
    async def test_consumer_unpin(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer group unpinning requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        jsm = js._jsm

        # create stream
        await js.add_stream(
            name="PRIORITIES",
            subjects=["foo"],
        )

        # create consumer with pinned priority policy and long TTL
        cinfo = await js.add_consumer(
            "PRIORITIES",
            nats.js.api.ConsumerConfig(
                priority_policy=nats.js.api.PriorityPolicy.PINNED,
                priority_timeout=50.0,
                priority_groups=["A"],
            ),
        )
        assert cinfo.config.priority_policy == nats.js.api.PriorityPolicy.PINNED

        # publish messages
        for i in range(100):
            await js.publish("foo", f"{i}".encode())

        # 1. First consumer gets pinned
        psub1 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        msgs = await psub1.fetch(1, timeout=0.5)
        assert len(msgs) == 1
        first_pin_id = msgs[0].headers.get("Nats-Pin-Id") if msgs[0].headers else None
        assert first_pin_id is not None
        await msgs[0].ack_sync()

        # 2. Second consumer can't get messages while first is pinned
        psub2 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        with pytest.raises(TimeoutError):
            await psub2.fetch(1, timeout=0.5)
        await psub2.unsubscribe()

        # 3. Manual unpin allows third consumer
        psub3 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )

        # Unpin the consumer
        await jsm.unpin_consumer(cinfo.stream_name, cinfo.name, "A")

        # Third consumer should now receive message with new pin ID
        msgs = await psub3.fetch(1, timeout=0.5)
        assert len(msgs) == 1
        new_pin_id = msgs[0].headers.get("Nats-Pin-Id") if msgs[0].headers else None
        assert new_pin_id is not None
        assert new_pin_id != first_pin_id

        await psub1.unsubscribe()
        await psub3.unsubscribe()

        # 4. Test unpin on non-existent consumer
        with pytest.raises(nats.js.errors.NotFoundError):
            await jsm.unpin_consumer("PRIORITIES", "nonexistent", "A")

        await nc.close()

    @async_test
    async def test_consumer_pin_id_mismatch_recovers(self):
        """A stale pin id is dropped and the fetch recovers within its own deadline."""
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 11:
            pytest.skip("consumer group pinning requires nats-server v2.11.0 or later")

        js = nc.jetstream()
        jsm = js._jsm

        await js.add_stream(name="PRIORITIES", subjects=["foo"])
        cinfo = await js.add_consumer(
            "PRIORITIES",
            nats.js.api.ConsumerConfig(
                priority_policy=nats.js.api.PriorityPolicy.PINNED,
                priority_timeout=50.0,
                priority_groups=["A"],
            ),
        )
        for i in range(10):
            await js.publish("foo", f"{i}".encode())

        # Both the single-message and batched paths must recover from a 423.
        for batch in (1, 2):
            psub = await js.pull_subscribe_bind(
                cinfo.name,
                cinfo.stream_name,
                priority_group="A",
            )
            msgs = await psub.fetch(1, timeout=1.0)
            for msg in msgs:
                await msg.ack_sync()
            stale_pin_id = psub.pin_id
            assert stale_pin_id is not None

            # Unpinning invalidates the id this subscription still holds, so the
            # next pull request is rejected with a 423.
            await jsm.unpin_consumer(cinfo.stream_name, cinfo.name, "A")
            assert psub.pin_id == stale_pin_id

            msgs = await psub.fetch(batch, timeout=2.0)
            assert len(msgs) == batch
            for msg in msgs:
                await msg.ack_sync()
            assert psub.pin_id is not None
            assert psub.pin_id != stale_pin_id

            await psub.unsubscribe()
            await jsm.unpin_consumer(cinfo.stream_name, cinfo.name, "A")

        await nc.close()

    @async_test
    async def test_consumer_prioritized(self):
        nc = await nats.connect()

        server_version = nc.connected_server_version
        if server_version.major == 2 and server_version.minor < 12:
            pytest.skip("consumer group priority requires nats-server v2.12.0 or later")

        js = nc.jetstream()

        # create stream
        await js.add_stream(
            name="PRIORITIES",
            subjects=["foo"],
        )

        # create consumer with prioritized priority policy
        cinfo = await js.add_consumer(
            "PRIORITIES",
            nats.js.api.ConsumerConfig(
                priority_policy=nats.js.api.PriorityPolicy.PRIORITIZED,
                priority_groups=["A"],
            ),
        )
        assert cinfo.config.priority_policy == nats.js.api.PriorityPolicy.PRIORITIZED

        # Test: Messages distributed based on priority
        # Higher priority (lower number) consumers get messages first

        # Create two consumer instances
        psub1 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )
        psub2 = await js.pull_subscribe_bind(
            cinfo.name,
            cinfo.stream_name,
            priority_group="A",
        )

        # publish 100 messages
        for i in range(100):
            await js.publish("foo", f"{i}".encode())

        # Start concurrent fetches:
        # psub1 with priority=1 (lower priority) requesting 100 messages
        # psub2 with priority=0 (higher priority) requesting 75 messages
        # Expected: psub2 gets 75 first, psub1 gets remaining 25
        # XXX subscription registration order matters, server may assign all requested
        #     messages to the first psub before the second one is registered

        fetch2_task = asyncio.create_task(psub2.fetch(75, timeout=2.0, priority=0))
        fetch1_task = asyncio.create_task(psub1.fetch(100, timeout=2.0, priority=1))

        # Wait for both fetches
        msgs1, msgs2 = await asyncio.gather(fetch1_task, fetch2_task)

        # psub2 (priority 0) should get 75 messages
        assert len(msgs2) == 75

        # psub1 (priority 1) should get remaining 25 messages
        assert len(msgs1) == 25

        for msg in msgs1 + msgs2:  # clean up
            await msg.ack_sync()

        await psub1.unsubscribe()
        await psub2.unsubscribe()
        await nc.close()


class MirroredDomainBucketsTest(HubLeafJetStreamServerTestCase):
    """
    KV and Object Store reads against buckets mirrored across JetStream
    domains (GH-505).  The mirror stream binds no subjects, so any code
    path that locates the backing stream by subject raises NotFoundError;
    reads must bind by stream name, matching the Go client.
    """

    async def wait_for_mirror(self, js, stream, messages, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                info = await js.stream_info(stream)
                if info.state.messages >= messages:
                    return info
            except NotFoundError:
                pass
            await asyncio.sleep(0.1)
        raise AssertionError(f"mirror stream {stream} did not catch up")

    @async_long_test
    async def test_object_store_get_from_cross_domain_mirror(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc_hub = await nats.connect(f"nats://127.0.0.1:{self.hub_port}", error_cb=error_handler)
        nc_leaf = await nats.connect(f"nats://127.0.0.1:{self.leaf_port}", error_cb=error_handler)
        js_hub = nc_hub.jetstream()
        js_leaf = nc_leaf.jetstream()

        obs_hub = await js_hub.create_object_store(bucket="MIRRORED")
        # Multiple chunks (default chunk size is 128k) plus a second object
        # so list() has more than one entry to report.
        blob = os.urandom(256 * 1024 + 17)
        await obs_hub.put("blob", blob)
        await obs_hub.put("small", b"tiny")
        origin = await js_hub.stream_info("OBJ_MIRRORED")

        # Mirror of the bucket's backing stream in the leaf domain: binds
        # no subjects, reachable only by stream name.
        await js_leaf.add_stream(
            name="OBJ_MIRRORED",
            mirror=nats.js.api.StreamSource(
                name="OBJ_MIRRORED",
                external=nats.js.api.ExternalStream(api=f"$JS.{self.hub_domain}.API"),
            ),
        )
        await self.wait_for_mirror(js_leaf, "OBJ_MIRRORED", origin.state.messages)

        obs_leaf = await js_leaf.object_store("MIRRORED")

        # get() reads chunks through an ordered consumer on the mirror.
        result = await obs_leaf.get("blob")
        assert result.data == blob
        assert result.info.name == "blob"

        # list() goes through watch(), the other subject-bound code path.
        entries = await obs_leaf.list()
        assert sorted(e.name for e in entries) == ["blob", "small"]

        assert len(errors) == 0
        await nc_hub.close()
        await nc_leaf.close()

    @async_long_test
    async def test_kv_get_and_keys_from_cross_domain_mirror(self):
        errors = []

        async def error_handler(e):
            print("Error:", e, type(e))
            errors.append(e)

        nc_hub = await nats.connect(f"nats://127.0.0.1:{self.hub_port}", error_cb=error_handler)
        nc_leaf = await nats.connect(f"nats://127.0.0.1:{self.leaf_port}", error_cb=error_handler)
        js_hub = nc_hub.jetstream()
        js_leaf = nc_leaf.jetstream()

        kv_hub = await js_hub.create_key_value(bucket="MIRRORED_KV")
        await kv_hub.put("one", b"1")
        await kv_hub.put("two", b"2")
        origin = await js_hub.stream_info("KV_MIRRORED_KV")

        # A KV mirror must keep the KV stream shape (the bucket accessor
        # validates max_msgs_per_subject), mirroring what `nats kv add
        # --mirror` does.
        await js_leaf.add_stream(
            name="KV_MIRRORED_KV",
            mirror=nats.js.api.StreamSource(
                name="KV_MIRRORED_KV",
                external=nats.js.api.ExternalStream(api=f"$JS.{self.hub_domain}.API"),
            ),
            max_msgs_per_subject=origin.config.max_msgs_per_subject,
        )
        await self.wait_for_mirror(js_leaf, "KV_MIRRORED_KV", origin.state.messages)

        kv_leaf = await js_leaf.key_value("MIRRORED_KV")

        # get() resolves messages on the mirror by stream name.
        entry = await kv_leaf.get("one")
        assert entry.value == b"1"

        # keys() consumes through watch(), which must bind by stream name.
        keys = await kv_leaf.keys()
        assert sorted(keys) == ["one", "two"]

        assert len(errors) == 0
        await nc_hub.close()
        await nc_leaf.close()
