#
# Copyright 2016-2021 The NATS Authors
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
import pytest

from nats.aio.msg import Msg
from nats.errors import MsgAlreadyAckdError, NotJSMessageError

# A JetStream ack subject without a domain, and one with a domain.
ACK_REPLY = "$JS.ACK.STREAM.CONSUMER.1.1.1.1638468000000000000.0"
ACK_REPLY_WITH_DOMAIN = "$JS.ACK.hub.abcdefghijklmnopqrstuvwxyz.STREAM.CONSUMER.1.1.1.1638468000000000000.0.r"
INBOX_REPLY = "_INBOX.abcdefghijklmnopqrstuvwxyz.0123456789"

ACK_METHODS = ["ack", "ack_sync", "nak", "in_progress", "term"]


class FakeClient:
    def __init__(self) -> None:
        self.published = []

    async def publish(self, subject, payload=b"", headers=None):
        self.published.append((subject, payload))

    async def request(self, subject, payload=b"", timeout=1.0):
        self.published.append((subject, payload))
        return Msg(_client=self, subject=subject, reply=subject)


def core_msg(reply=INBOX_REPLY):
    client = FakeClient()
    return client, Msg(_client=client, subject="orders.new", reply=reply, data=b"{}")


@pytest.mark.parametrize("method", ACK_METHODS)
async def test_ack_raises_on_a_reply_inbox(method):
    client, msg = core_msg()
    with pytest.raises(NotJSMessageError):
        await getattr(msg, method)()
    assert client.published == []


@pytest.mark.parametrize("method", ACK_METHODS)
async def test_ack_raises_without_a_reply(method):
    client, msg = core_msg(reply="")
    with pytest.raises(NotJSMessageError):
        await getattr(msg, method)()
    assert client.published == []


@pytest.mark.parametrize("reply", [ACK_REPLY, ACK_REPLY_WITH_DOMAIN])
async def test_ack_publishes_to_a_jetstream_ack_subject(reply):
    client = FakeClient()
    msg = Msg(_client=client, subject="orders.new", reply=reply, data=b"{}")

    await msg.ack()
    assert client.published == [(reply, b"")]
    assert msg.is_acked


@pytest.mark.parametrize(
    "method,payload",
    [("nak", Msg.Ack.Nak), ("term", Msg.Ack.Term), ("in_progress", Msg.Ack.Progress)],
)
async def test_ack_payloads_reach_a_jetstream_ack_subject(method, payload):
    client = FakeClient()
    msg = Msg(_client=client, subject="orders.new", reply=ACK_REPLY, data=b"{}")

    await getattr(msg, method)()
    assert client.published == [(ACK_REPLY, payload)]


async def test_second_ack_raises_msg_already_ackd():
    client = FakeClient()
    msg = Msg(_client=client, subject="orders.new", reply=ACK_REPLY, data=b"{}")

    await msg.ack()
    with pytest.raises(MsgAlreadyAckdError):
        await msg.ack()
    assert client.published == [(ACK_REPLY, b"")]
