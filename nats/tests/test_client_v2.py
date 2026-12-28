import unittest

from nats.aio.errors import *

import nats
from tests.utils import *


class HeadersTest(SingleServerTestCase):
    @async_test
    async def test_simple_headers(self):
        nc = await nats.connect()

        sub = await nc.subscribe("foo")
        await nc.flush()
        await nc.publish("foo", b"hello world", headers={"foo": "bar", "hello": "world-1"})

        msg = await sub.next_msg()
        self.assertTrue(msg.headers != None)
        self.assertEqual(len(msg.headers), 2)

        self.assertEqual(msg.headers["foo"], "bar")
        self.assertEqual(msg.headers["hello"], "world-1")

        await nc.close()

    @async_test
    async def test_request_with_headers(self):
        nc = await nats.connect()

        async def service(msg):
            # Add another header
            msg.headers["quux"] = "quuz"
            await msg.respond(b"OK!")

        await nc.subscribe("foo", cb=service)
        await nc.flush()
        msg = await nc.request("foo", b"hello world", headers={"foo": "bar", "hello": "world"})

        self.assertTrue(msg.headers != None)
        self.assertEqual(len(msg.headers), 3)
        self.assertEqual(msg.headers["foo"], "bar")
        self.assertEqual(msg.headers["hello"], "world")
        self.assertEqual(msg.headers["quux"], "quuz")
        self.assertEqual(msg.data, b"OK!")

        await nc.close()

    @async_test
    async def test_empty_headers(self):
        nc = await nats.connect()

        sub = await nc.subscribe("foo")
        await nc.flush()
        await nc.publish("foo", b"hello world", headers={"": ""})

        msg = await sub.next_msg()
        self.assertTrue(msg.headers == None)

        # Empty long key
        await nc.publish("foo", b"hello world", headers={"      ": ""})
        msg = await sub.next_msg()
        self.assertTrue(msg.headers == None)

        # Empty long key
        await nc.publish("foo", b"hello world", headers={"": "                  "})
        msg = await sub.next_msg()
        self.assertTrue(msg.headers == None)

        hdrs = {
            "timestamp": "2022-06-15T19:08:14.639020",
            "type": "rpc",
            "command": "publish_state",
            "trace_id": "",
            "span_id": "",
        }
        await nc.publish("foo", b"Hello from Python!", headers=hdrs)
        msg = await sub.next_msg()
        self.assertEqual(msg.headers, hdrs)

        await nc.close()

    @async_test
    async def test_invalid_header_key(self):
        nc = await nats.connect()

        for key in ["foo bar", "foo:bar", "foo\r\nbar", "foo\tbar", "foo\x7f", "f\u00f6\u00f6"]:
            with self.assertRaises(nats.errors.BadHeaderError) as cm:
                await nc.publish("foo", b"hello world", headers={key: "bar"})
            self.assertEqual(cm.exception.key, key)
            self.assertIn(repr(key), str(cm.exception))

        # Any printable ASCII character except the colon is accepted.
        sub = await nc.subscribe("foo")
        await nc.flush()
        hdrs = {"Nats-Msg-Id": "1", "x_y.z": "2", "!#$%&'*+-^`|~": "3", "foo/bar": "4", '(a)<b>[c]{d}"e",;=?@\\': "5"}
        await nc.publish("foo", b"hello world", headers=hdrs)
        msg = await sub.next_msg()
        self.assertEqual(msg.headers, hdrs)

        await nc.close()

    @async_test
    async def test_header_value_sanitized(self):
        nc = await nats.connect()

        sub = await nc.subscribe("foo")
        await nc.flush()

        # CR/LF in a value cannot terminate the header line or inject
        # additional headers; it is replaced by spaces and trimmed.
        await nc.publish("foo", b"hello world", headers={"foo": "  bar\r\nInjected: yes\n  "})
        msg = await sub.next_msg()
        self.assertEqual(msg.headers, {"foo": "bar  Injected: yes"})
        self.assertEqual(msg.data, b"hello world")

        await nc.close()


if __name__ == "__main__":
    import sys

    runner = unittest.TextTestRunner(stream=sys.stdout)
    unittest.main(verbosity=2, exit=False, testRunner=runner)
