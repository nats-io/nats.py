import json
import unittest
from unittest import mock

from nats.aio.msg import Msg
from nats.js.manager import JetStreamManager


class DirectGetMsgTest(unittest.IsolatedAsyncioTestCase):
    async def test_next_by_subject_without_seq(self):
        headers = {"Nats-Subject": "foo", "Nats-Sequence": "1"}
        nc = mock.Mock()
        nc.request = mock.AsyncMock(return_value=Msg(nc, data=b"first", headers=headers))

        await JetStreamManager(nc).get_msg("S", subject="foo", next=True, direct=True)

        # "DIRECT.GET.S.foo" would return the last message on the subject instead.
        req_subject, data = nc.request.call_args.args
        self.assertEqual(req_subject, "$JS.API.DIRECT.GET.S")
        self.assertEqual(json.loads(data)["next_by_subj"], "foo")
