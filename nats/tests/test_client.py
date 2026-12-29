import asyncio
import http.client
import json
import os
import signal
import ssl
import time
from typing import List, Optional
import unittest
import urllib
from unittest import mock

import nats.errors
import pytest
from nats.aio.client import Client as NATS
from nats.aio.client import PING_PROTO, ServerVersion, __version__

import nats
from tests.utils import (
    ClusteringDiscoveryAuthTestCase,
    ClusteringTestCase,
    MultiServerAuthTestCase,
    MultiServerAuthTokenTestCase,
    MultiTLSServerAuthTestCase,
    NoAuthUserServerTestCase,
    SingleServerTestCase,
    TLSServerHandshakeFirstTestCase,
    TLSServerTestCase,
    async_test,
)


@pytest.mark.asyncio
async def test_connect_does_not_retry_permission_error():
    nc = NATS()
    attempts = 0

    async def select_server():
        pass

    async def raise_permission_error():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise PermissionError("credentials file is unreadable")
        raise nats.errors.NoServersError

    async def close(*args, **kwargs):
        pass

    nc._select_next_server = select_server
    nc._process_connect_init = raise_permission_error
    nc._close = close

    with pytest.raises(PermissionError, match="credentials file is unreadable"):
        await nc.connect(
            servers=["nats://127.0.0.1:4222"],
            max_reconnect_attempts=0,
            user_credentials="unreadable.creds",
        )

    assert attempts == 1


class _FakeTransport:
    """Minimal Transport test double.

    Records write() calls (handshake path) separately from writelines()
    calls (pending buffer flushes). If info is set, readline() serves it
    once then blocks, which parks a connect handshake awaiting PONG while
    the client is still CONNECTING. If reset_on_drain is set, drain()
    raises ConnectionResetError, modeling a peer that reset the
    connection before close().
    """

    def __init__(self, info: Optional[bytes] = None, reset_on_drain: bool = False):
        self.written: List[bytes] = []
        self.batches: List[List[bytes]] = []
        self._info = b"INFO " + info + b"\r\n" if info is not None else None
        self._reset_on_drain = reset_on_drain
        self.ping_sent = asyncio.Event()

    async def connect(self, *args, **kwargs):
        pass

    async def connect_tls(self, *args, **kwargs):
        pass

    def write(self, payload: bytes):
        self.written.append(payload)
        if payload == PING_PROTO:
            self.ping_sent.set()

    def writelines(self, payload):
        self.batches.append(list(payload))

    async def read(self, buffer_size: int) -> bytes:
        await asyncio.Event().wait()  # block until cancelled

    async def readline(self) -> bytes:
        if self._info is not None:
            self._info, info = None, self._info
            return info
        await asyncio.Event().wait()  # block until cancelled

    async def drain(self):
        if self._reset_on_drain:
            raise ConnectionResetError("connection reset by peer")

    async def wait_closed(self):
        pass

    def close(self):
        pass

    def at_eof(self) -> bool:
        return False


@pytest.mark.asyncio
async def test_close_during_connect_handshake_does_not_flush_pending():
    # A command buffered while the connection is down must not be written
    # into a transport whose handshake is still in flight: the server
    # expects CONNECT next and rejects anything else with a protocol
    # violation.
    nc = NATS()
    nc.options.update(
        {
            "verbose": False,
            "pedantic": False,
            "name": None,
            "no_echo": None,
            "token": None,
            "user": None,
            "password": None,
            "tls_handshake_first": False,
            "connect_timeout": 2,
        }
    )
    transport = _FakeTransport(info=json.dumps({"max_payload": 1048576}).encode())
    nc._transport = transport
    nc._current_server = mock.Mock(tls_name=None, uri=urllib.parse.urlparse("nats://127.0.0.1:4222"))
    nc._status = NATS.RECONNECTING

    # A command that got buffered while the previous transport was down.
    nc._pending.append(b"PUB stale 5\r\nstale\r\n")
    nc._pending_data_size = len(b"PUB stale 5\r\nstale\r\n")

    handshake = asyncio.create_task(nc._process_connect_init())
    try:
        # Wait until CONNECT and PING are written and the handshake is
        # parked awaiting PONG.
        await asyncio.wait_for(transport.ping_sent.wait(), 2)
        assert nc.is_connecting

        await nc.close()

        # The half-handshaked transport must not receive the buffered command.
        assert transport.batches == []
    finally:
        handshake.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handshake


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,expected_batches",
    [
        # Final flush of pending commands: a peer that already reset the
        # connection must not make close() raise.
        (NATS.DISCONNECTED, [[b"PUB stale 5\r\nstale\r\n"]]),
        # Handshake in flight: pending commands are not injected, and the
        # drain of the handshake data must not raise either.
        (NATS.CONNECTING, []),
    ],
    ids=["connected", "connecting"],
)
async def test_close_swallows_connection_reset_error(status, expected_batches):
    nc = NATS()
    nc._status = status
    nc._current_server = mock.Mock(tls_name=None, uri=urllib.parse.urlparse("nats://127.0.0.1:4222"))
    transport = _FakeTransport(reset_on_drain=True)
    nc._transport = transport
    nc._pending.append(b"PUB stale 5\r\nstale\r\n")
    nc._pending_data_size = len(b"PUB stale 5\r\nstale\r\n")

    await nc.close()

    assert transport.batches == expected_batches


class ClientReconnectPermissionErrorTest(unittest.IsolatedAsyncioTestCase):
    async def test_reconnect_does_not_retry_permission_error(self):
        nc = NATS()
        nc._status = NATS.RECONNECTING
        nc.options["dont_randomize"] = True
        permission_error = PermissionError("credentials file is unreadable")
        server = mock.Mock(reconnects=0)
        nc._current_server = server
        transport = mock.Mock()

        async def select_server():
            nc._current_server = server
            nc._transport = transport

        with mock.patch.object(nc, "_select_next_server", side_effect=select_server) as select:
            with mock.patch.object(
                nc, "_process_connect_init", side_effect=[permission_error, nats.errors.NoServersError()]
            ) as connect_init:
                with mock.patch.object(nc, "_error_cb", new_callable=mock.AsyncMock) as error_cb:
                    with mock.patch.object(nc, "close") as close:
                        with self.assertRaises(PermissionError) as raised:
                            await nc._attempt_reconnect()

                        self.assertIs(raised.exception, permission_error)
                        select.assert_awaited_once()
                        connect_init.assert_awaited_once()
                        error_cb.assert_not_awaited()
                        close.assert_not_awaited()
                        self.assertEqual(server.reconnects, 0)
                        self.assertEqual(nc.stats["reconnects"], 0)


class ClientConnectAuthConfigTest(unittest.IsolatedAsyncioTestCase):
    async def test_connect_with_user_jwt_cb_only_sets_auth_configured(self):
        nc = NATS()
        server = mock.Mock(reconnects=0)
        jwt_cb = mock.Mock(return_value=bytearray(b"bearer-jwt"))

        async def select_server():
            nc._current_server = server

        with mock.patch.object(nc, "_select_next_server", side_effect=select_server):
            with mock.patch.object(nc, "_process_connect_init", new_callable=mock.AsyncMock):
                await nc.connect(user_jwt_cb=jwt_cb)

        self.assertTrue(nc._auth_configured)
        self.assertIs(nc._user_jwt_cb, jwt_cb)
        self.assertIsNone(nc._signature_cb)
        options = json.loads(nc._connect_command()[len(b"CONNECT ") :])
        self.assertEqual(options["jwt"], "bearer-jwt")
        self.assertNotIn("sig", options)
        self.assertNotIn("nkey", options)
        self.assertNotIn("user", options)
        jwt_cb.assert_called_once_with()


class ClientUtilsTest(unittest.TestCase):
    def signed_client(self, jwt_auth=True):
        nc = NATS()
        nc.options.update(
            verbose=False,
            pedantic=False,
            name=None,
            no_echo=False,
            user=None,
            password=None,
            token=None,
        )
        nc._auth_configured = True
        nc._server_info["nonce"] = "test-nonce"
        nc._signature_cb = mock.Mock(return_value=b"test-signature")
        if jwt_auth:
            nc._user_jwt_cb = mock.Mock(return_value=b"test-jwt")
        else:
            nc._public_nkey = "test-public-nkey"
        return nc

    def test_signed_connect_command_with_password(self):
        for jwt_auth in (True, False):
            for password in (None, "", "test-password"):
                with self.subTest(jwt_auth=jwt_auth, password=password):
                    nc = self.signed_client(jwt_auth)
                    nc.options["password"] = password
                    options = json.loads(nc._connect_command()[len(b"CONNECT ") :])

                    self.assertEqual(options["sig"], "test-signature")
                    nc._signature_cb.assert_called_once_with("test-nonce")
                    if jwt_auth:
                        self.assertEqual(options["jwt"], "test-jwt")
                    else:
                        self.assertEqual(options["nkey"], "test-public-nkey")
                    if password is None:
                        self.assertNotIn("pass", options)
                    else:
                        self.assertEqual(options["pass"], password)
                    self.assertNotIn("user", options)
                    self.assertNotIn("auth_token", options)

    def test_signed_connect_command_refreshes_password_callback(self):
        for jwt_auth in (True, False):
            with self.subTest(jwt_auth=jwt_auth):
                nc = self.signed_client(jwt_auth)
                password = mock.Mock(side_effect=["first-password", "next-password"])
                nc.options["password"] = password

                first = json.loads(nc._connect_command()[len(b"CONNECT ") :])
                second = json.loads(nc._connect_command()[len(b"CONNECT ") :])

                self.assertEqual(first["pass"], "first-password")
                self.assertEqual(second["pass"], "next-password")
                self.assertEqual(password.call_args_list, [mock.call(), mock.call()])

    def test_signed_connect_command_with_password_and_token(self):
        nc = self.signed_client()
        nc.options["password"] = "test-password"
        token = mock.Mock(return_value="test-token")
        nc.options["token"] = token

        options = json.loads(nc._connect_command()[len(b"CONNECT ") :])

        self.assertEqual(options["jwt"], "test-jwt")
        self.assertEqual(options["sig"], "test-signature")
        self.assertEqual(options["pass"], "test-password")
        self.assertEqual(options["auth_token"], "test-token")
        token.assert_called_once_with()

    def test_jwt_connect_command_without_signature_cb(self):
        for jwt_value in (b"test-jwt", bytearray(b"test-jwt")):
            for include_nonce in (True, False):
                with self.subTest(jwt_type=type(jwt_value).__name__, include_nonce=include_nonce):
                    nc = NATS()
                    nc.options.update(
                        verbose=False,
                        pedantic=False,
                        name=None,
                        no_echo=False,
                        user=None,
                        password=None,
                        token=None,
                    )
                    nc._auth_configured = True
                    if include_nonce:
                        nc._server_info["nonce"] = "test-nonce"
                    nc._user_jwt_cb = mock.Mock(return_value=jwt_value)

                    options = json.loads(nc._connect_command()[len(b"CONNECT ") :])

                    self.assertEqual(options["jwt"], "test-jwt")
                    self.assertNotIn("sig", options)
                    self.assertNotIn("nkey", options)
                    self.assertNotIn("user", options)
                    nc._user_jwt_cb.assert_called_once_with()

    def test_jwt_connect_command_with_signature_cb_without_nonce(self):
        for nonce in (None, ""):
            with self.subTest(nonce=nonce):
                nc = self.signed_client(jwt_auth=True)
                if nonce is None:
                    nc._server_info.pop("nonce", None)
                else:
                    nc._server_info["nonce"] = nonce

                options = json.loads(nc._connect_command()[len(b"CONNECT ") :])

                self.assertEqual(options["jwt"], "test-jwt")
                self.assertNotIn("sig", options)
                self.assertNotIn("nkey", options)
                self.assertNotIn("user", options)
                nc._signature_cb.assert_not_called()
                nc._user_jwt_cb.assert_called_once_with()

    def test_jwt_connect_command_without_signature_cb_with_password_and_token(self):
        nc = NATS()
        nc.options.update(
            verbose=False,
            pedantic=False,
            name=None,
            no_echo=False,
            user=None,
            password="test-password",
            token="test-token",
        )
        nc._auth_configured = True
        nc._server_info["nonce"] = "test-nonce"
        nc._user_jwt_cb = mock.Mock(return_value=b"test-jwt")

        options = json.loads(nc._connect_command()[len(b"CONNECT ") :])

        self.assertEqual(options["jwt"], "test-jwt")
        self.assertNotIn("sig", options)
        self.assertNotIn("nkey", options)
        self.assertNotIn("user", options)
        self.assertEqual(options["pass"], "test-password")
        self.assertEqual(options["auth_token"], "test-token")
        nc._user_jwt_cb.assert_called_once_with()

    def test_default_connect_command(self):
        nc = NATS()
        nc.options["verbose"] = False
        nc.options["pedantic"] = False
        nc.options["auth_required"] = False
        nc.options["name"] = None
        nc.options["no_echo"] = False
        got = nc._connect_command()
        expected = f'CONNECT {{"echo": true, "lang": "python3", "pedantic": false, "protocol": 1, "verbose": false, "version": "{__version__}"}}\r\n'
        self.assertEqual(expected.encode(), got)

    def test_default_connect_command_with_name(self):
        nc = NATS()
        nc.options["verbose"] = False
        nc.options["pedantic"] = False
        nc.options["auth_required"] = False
        nc.options["name"] = "secret"
        nc.options["no_echo"] = False
        got = nc._connect_command()
        expected = f'CONNECT {{"echo": true, "lang": "python3", "name": "secret", "pedantic": false, "protocol": 1, "verbose": false, "version": "{__version__}"}}\r\n'
        self.assertEqual(expected.encode(), got)

    def test_semver_parsing(self):
        # Test common versions for the NATS Server.
        v = ServerVersion("2.10.26")
        self.assertEqual(2, v.major)
        self.assertEqual(10, v.minor)
        self.assertEqual(26, v.patch)

        v = ServerVersion("2.10.26+foo")
        self.assertEqual(2, v.major)
        self.assertEqual(10, v.minor)
        self.assertEqual(26, v.patch)
        self.assertEqual("foo", v.build)

        v = ServerVersion("2.11.1-RC.1")
        self.assertEqual(2, v.major)
        self.assertEqual(11, v.minor)
        self.assertEqual(1, v.patch)
        self.assertEqual("RC.1", v.prerelease)

        v = ServerVersion("2.11.1-RC.1+syn1")
        self.assertEqual(2, v.major)
        self.assertEqual(11, v.minor)
        self.assertEqual(1, v.patch)
        self.assertEqual("RC.1", v.prerelease)
        self.assertEqual("syn1", v.build)

        v = ServerVersion("2.11.1-beta+syn2")
        self.assertEqual(2, v.major)
        self.assertEqual(11, v.minor)
        self.assertEqual(1, v.patch)
        self.assertEqual("beta", v.prerelease)
        self.assertEqual("syn2", v.build)
        self.assertEqual("beta+syn2", v.dev)

        v = ServerVersion("2.11.1-dev")
        self.assertEqual(2, v.major)
        self.assertEqual(11, v.minor)
        self.assertEqual(1, v.patch)
        self.assertEqual("dev", v.prerelease)
        self.assertEqual("", v.build)
        self.assertEqual("dev", v.dev)

        with self.assertRaises(ValueError):
            v = ServerVersion("aaaaaaaaa")
            v.major

        with self.assertRaises(ValueError):
            v = ServerVersion("2.11.1!dev")
            v.major

        with self.assertRaises(ValueError):
            v = ServerVersion("")
            v.major

        # Check that some common server versions do not panic.
        versions = [
            "2.2.2",
            "2.2.2",
            "2.2.2",
            "2.2.2-prerelease+meta",
            "2.2.2+meta",
            "2.2.2+meta-valid",
            "2.2.2-alpha",
            "2.2.2-beta",
            "2.2.2-alpha.beta",
            "2.2.2-alpha.beta.1",
            "2.2.2-alpha.1",
            "2.2.2-alpha0.valid",
            "2.2.2-alpha.0valid",
            "2.2.2-alpha-a.b-c-somethinglong+build.1-aef.1-its-okay",
            "2.2.2-rc.1+build.1",
            "2.2.2-rc.1+build.123",
            "2.2.2-RC.1+build.1",
            "2.2.2-RC.1+build.123",
            "2.2.2-rc.1",
            "2.2.2-RC.1",
            "2.2.2-RC.1+foo",
            "2.2.2-beta",
            "2.2.2-DEV-SNAPSHOT",
            "2.2.2-SNAPSHOT-123",
            "2.2.2",
            "2.2.2",
            "2.2.2",
            "2.2.2+build.1848",
            "2.2.2-alpha.1227",
            "2.2.2-alpha+beta",
        ]
        for version in versions:
            v = ServerVersion(version)
            self.assertEqual(v.major, 2)
            self.assertEqual(v.minor, 2)
            self.assertTrue(v.patch, 2)


class ProcessHeadersTest(unittest.IsolatedAsyncioTestCase):
    """Regression tests for `_process_headers` (#491, #924).

    The default email-parser path silently dropped non-ASCII header
    values via the swallowed `_default_error_callback`. The byte-level
    parser introduced in this change handles them and matches the
    nats-py header contract on the inline-status / heartbeat branches.
    """

    async def test_non_ascii_value_does_not_drop_dict(self):
        nc = NATS()
        raw = b"NATS/1.0\r\nNats-Msg-Id: ABC\xc2\xa3DEF\r\nfoo: bar\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertIsNotNone(hdr)
        assert hdr is not None  # for the type checker
        self.assertEqual(hdr["Nats-Msg-Id"], "ABC£DEF")
        self.assertEqual(hdr["foo"], "bar")

    async def test_standard_block(self):
        nc = NATS()
        raw = b"NATS/1.0\r\nevent_id: abc-123\r\nNats-Msg-Id: 1234\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertEqual(hdr, {"event_id": "abc-123", "Nats-Msg-Id": "1234"})

    async def test_inline_status_only(self):
        nc = NATS()
        hdr = await nc._process_headers(b"NATS/1.0 404\r\n\r\n")
        self.assertEqual(hdr, {"Status": "404"})

    async def test_inline_status_with_description(self):
        nc = NATS()
        hdr = await nc._process_headers(b"NATS/1.0 503 No Responders\r\n\r\n")
        self.assertEqual(hdr, {"Status": "503", "Description": "No Responders"})

    async def test_heartbeat_with_status_and_headers(self):
        nc = NATS()
        raw = b"NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 1016\r\nNats-Last-Stream: 1024\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertIsNotNone(hdr)
        assert hdr is not None
        self.assertEqual(hdr["Status"], "100")
        self.assertEqual(hdr["Description"], "Idle Heartbeat")
        self.assertEqual(hdr["Nats-Last-Consumer"], "1016")
        self.assertEqual(hdr["Nats-Last-Stream"], "1024")

    async def test_value_with_multiple_colons(self):
        nc = NATS()
        raw = b"NATS/1.0\r\nNats-Msg-Id: a:b:c:d\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertEqual(hdr, {"Nats-Msg-Id": "a:b:c:d"})

    async def test_empty_returns_none(self):
        nc = NATS()
        self.assertIsNone(await nc._process_headers(b""))
        self.assertIsNone(await nc._process_headers(None))

    async def test_non_ascii_in_name_is_skipped_not_replaced(self):
        """Malformed name with non-ASCII bytes is dropped rather than
        emitting a U+FFFD-laced key that's unreachable via normal
        lookup. Sibling well-formed lines still parse."""
        nc = NATS()
        raw = b"NATS/1.0\r\nbad\xc2\xa3name: x\r\nfoo: bar\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertEqual(hdr, {"foo": "bar"})

    async def test_value_optional_whitespace_after_colon(self):
        """OWS handling — `Name:Value` (no space), `Name:\\tValue` (tab),
        and `Name:   Value` (multiple spaces) all parse. Matches what
        `email.parser` did via header normalisation."""
        nc = NATS()
        raw = b"NATS/1.0\r\na:nospace\r\nb:\ttab\r\nc:   triple\r\n\r\n"
        hdr = await nc._process_headers(raw)
        self.assertEqual(hdr, {"a": "nospace", "b": "tab", "c": "triple"})


class ClientTest(SingleServerTestCase):
    @async_test
    async def test_default_connect(self):
        nc = await nats.connect()
        self.assertIn("server_id", nc._server_info)
        self.assertIn("client_id", nc._server_info)
        self.assertIn("max_payload", nc._server_info)
        self.assertEqual(nc._server_info["max_payload"], nc.max_payload)
        self.assertTrue(nc.max_payload > 0)
        self.assertTrue(nc.is_connected)
        self.assertTrue(nc.client_id > 0)
        self.assertIsNotNone(nc.client_ip)
        self.assertEqual(type(nc.connected_url), urllib.parse.ParseResult)
        await nc.close()

        self.assertEqual(nc.connected_url, None)
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)
        self.assertIsNone(nc.client_id)
        self.assertIsNone(nc.client_ip)

    @async_test
    async def test_connected_server_version(self):
        nc = await nats.connect()
        version = nc.connected_server_version
        self.assertEqual(version.major, 2)
        self.assertTrue(version.minor is not None)
        self.assertTrue(version.patch is not None)
        await nc.close()

    @async_test
    async def test_default_module_connect(self):
        nc = await nats.connect()
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    def test_connect_syntax_sugar(self):
        nc = NATS()
        nc._setup_server_pool(["nats://127.0.0.1:4222", "nats://127.0.0.1:4223", "nats://127.0.0.1:4224"])
        self.assertEqual(3, len(nc._server_pool))

        nc = NATS()
        nc._setup_server_pool("nats://127.0.0.1:4222")
        self.assertEqual(1, len(nc._server_pool))

        nc = NATS()
        nc._setup_server_pool("127.0.0.1:4222")
        self.assertEqual(1, len(nc._server_pool))

        nc = NATS()
        nc._setup_server_pool("nats://127.0.0.1:")
        self.assertEqual(1, len(nc._server_pool))

        nc = NATS()
        nc._setup_server_pool("127.0.0.1")
        self.assertEqual(1, len(nc._server_pool))
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        nc = NATS()
        nc._setup_server_pool("demo.nats.io")
        self.assertEqual(1, len(nc._server_pool))
        self.assertEqual("demo.nats.io", nc._server_pool[0].uri.hostname)
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        nc = NATS()
        nc._setup_server_pool("localhost:")
        self.assertEqual(1, len(nc._server_pool))
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        nc = NATS()
        with self.assertRaises(nats.errors.Error):
            nc._setup_server_pool("::")
        self.assertEqual(0, len(nc._server_pool))

        nc = NATS()
        with self.assertRaises(nats.errors.Error):
            nc._setup_server_pool("nats://")

        nc = NATS()
        with self.assertRaises(nats.errors.Error):
            nc._setup_server_pool("://")
        self.assertEqual(0, len(nc._server_pool))

        nc = NATS()
        with self.assertRaises(nats.errors.Error):
            nc._setup_server_pool("")
        self.assertEqual(0, len(nc._server_pool))

        # Auth examples
        nc = NATS()
        nc._setup_server_pool("hello:world@demo.nats.io:4222")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("hello", uri.username)
        self.assertEqual("world", uri.password)

        nc = NATS()
        nc._setup_server_pool("hello:@demo.nats.io:4222")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("hello", uri.username)
        self.assertEqual("", uri.password)

        nc = NATS()
        nc._setup_server_pool(":@demo.nats.io:4222")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("", uri.username)
        self.assertEqual("", uri.password)

        nc = NATS()
        nc._setup_server_pool("@demo.nats.io:4222")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("", uri.username)
        self.assertEqual(None, uri.password)

        nc = NATS()
        nc._setup_server_pool("@demo.nats.io:")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        # The empty userinfo before "@" round-trips as username="" —
        # same as "@demo.nats.io" below.
        self.assertEqual("", uri.username)
        self.assertEqual(None, uri.password)

        nc = NATS()
        nc._setup_server_pool("@demo.nats.io")
        self.assertEqual(1, len(nc._server_pool))
        uri = nc._server_pool[0].uri
        self.assertEqual("demo.nats.io", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("", uri.username)
        self.assertEqual(None, uri.password)

        nc = NATS()
        nc._setup_server_pool("ws://localhost")
        nc._setup_server_pool("wss://localhost")
        self.assertEqual(2, len(nc._server_pool))
        self.assertEqual("ws", nc._server_pool[0].uri.scheme)
        self.assertEqual(None, nc._server_pool[0].uri.port)
        self.assertEqual("wss", nc._server_pool[1].uri.scheme)
        self.assertEqual(None, nc._server_pool[1].uri.port)

    def test_connect_string_preserves_scheme_and_userinfo_on_port_default(self):
        # The port-default rewrite must preserve the original scheme,
        # userinfo, and IPv6 brackets.
        nc = NATS()
        nc._setup_server_pool("tls://connect.ngs.global")
        self.assertEqual(1, len(nc._server_pool))
        self.assertEqual("tls", nc._server_pool[0].uri.scheme)
        self.assertEqual("connect.ngs.global", nc._server_pool[0].uri.hostname)
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        nc = NATS()
        nc._setup_server_pool("nats://TOKEN@host")
        uri = nc._server_pool[0].uri
        self.assertEqual("nats", uri.scheme)
        self.assertEqual("host", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("TOKEN", uri.username)
        self.assertEqual(None, uri.password)

        nc = NATS()
        nc._setup_server_pool("tls://user:pass@host")
        uri = nc._server_pool[0].uri
        self.assertEqual("tls", uri.scheme)
        self.assertEqual("host", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("user", uri.username)
        self.assertEqual("pass", uri.password)

        # IPv6 brackets must round-trip too — the previous rewrite fed
        # the bracketless hostname back into urlparse, producing a
        # broken URL.
        nc = NATS()
        nc._setup_server_pool("nats://[::1]")
        self.assertEqual("::1", nc._server_pool[0].uri.hostname)
        self.assertEqual(4222, nc._server_pool[0].uri.port)

    def test_connect_list_defaults_missing_port(self):
        # List entries with no port (e.g. "tls://connect.ngs.global")
        # default to :4222, matching the single-string path.
        nc = NATS()
        nc._setup_server_pool(["tls://connect.ngs.global"])
        self.assertEqual(1, len(nc._server_pool))
        self.assertEqual("tls", nc._server_pool[0].uri.scheme)
        self.assertEqual("connect.ngs.global", nc._server_pool[0].uri.hostname)
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        # Mixed entries: explicit port preserved, missing port defaulted,
        # tls/nats schemes preserved per-entry.
        nc = NATS()
        nc._setup_server_pool(["nats://a", "nats://b:4223", "tls://c"])
        self.assertEqual(3, len(nc._server_pool))
        self.assertEqual(
            ("nats", "a", 4222),
            (
                nc._server_pool[0].uri.scheme,
                nc._server_pool[0].uri.hostname,
                nc._server_pool[0].uri.port,
            ),
        )
        self.assertEqual(
            ("nats", "b", 4223),
            (
                nc._server_pool[1].uri.scheme,
                nc._server_pool[1].uri.hostname,
                nc._server_pool[1].uri.port,
            ),
        )
        self.assertEqual(
            ("tls", "c", 4222),
            (
                nc._server_pool[2].uri.scheme,
                nc._server_pool[2].uri.hostname,
                nc._server_pool[2].uri.port,
            ),
        )

        # Userinfo must round-trip through the port-default rewrite.
        nc = NATS()
        nc._setup_server_pool(["nats://user:pass@host"])
        uri = nc._server_pool[0].uri
        self.assertEqual("host", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("user", uri.username)
        self.assertEqual("pass", uri.password)

        # IPv6 brackets must round-trip too.
        nc = NATS()
        nc._setup_server_pool(["nats://[::1]"])
        self.assertEqual("::1", nc._server_pool[0].uri.hostname)
        self.assertEqual(4222, nc._server_pool[0].uri.port)

        # ws/wss carve-out: list path leaves the port unset, mirroring
        # the single-string path (test_connect_syntax_sugar above).
        nc = NATS()
        nc._setup_server_pool(["ws://host", "wss://host"])
        self.assertEqual(None, nc._server_pool[0].uri.port)
        self.assertEqual(None, nc._server_pool[1].uri.port)

    def test_parse_server_uri_keeps_scheme(self):
        # A URL without a port must keep its scheme.
        uri = NATS._parse_server_uri("tls://connect.ngs.global")
        self.assertEqual("tls", uri.scheme)
        self.assertEqual("connect.ngs.global", uri.hostname)
        self.assertEqual(4222, uri.port)

        # Regression guard: an explicit port already worked.
        uri = NATS._parse_server_uri("tls://connect.ngs.global:4222")
        self.assertEqual("tls", uri.scheme)
        self.assertEqual(4222, uri.port)

        uri = NATS._parse_server_uri("nats://demo.nats.io")
        self.assertEqual("nats", uri.scheme)
        self.assertEqual(4222, uri.port)

        # Websocket schemes keep their scheme and get no default port.
        for url, scheme in (("ws://localhost", "ws"), ("wss://localhost", "wss")):
            uri = NATS._parse_server_uri(url)
            self.assertEqual(scheme, uri.scheme)
            self.assertEqual(None, uri.port)

        # A URL with no scheme still defaults to nats.
        uri = NATS._parse_server_uri("demo.nats.io:4222")
        self.assertEqual("nats", uri.scheme)
        self.assertEqual(4222, uri.port)

        uri = NATS._parse_server_uri("demo.nats.io")
        self.assertEqual("nats", uri.scheme)
        self.assertEqual(4222, uri.port)

        # The default port must not discard the user and password.
        uri = NATS._parse_server_uri("tls://hello:world@connect.ngs.global")
        self.assertEqual("tls", uri.scheme)
        self.assertEqual("connect.ngs.global", uri.hostname)
        self.assertEqual(4222, uri.port)
        self.assertEqual("hello", uri.username)
        self.assertEqual("world", uri.password)

    @async_test
    async def test_connect_no_servers_on_connect_init(self):
        nc = NATS()
        with self.assertRaises(nats.errors.NoServersError):
            await nc.connect(
                servers=["nats://127.0.0.1:4221"],
                max_reconnect_attempts=2,
                reconnect_time_wait=0.2,
            )

    @async_test
    async def test_publish(self):
        nc = NATS()
        await nc.connect()
        for i in range(0, 100):
            await nc.publish(f"hello.{i}", b"A")

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.publish("", b"")

        await nc.flush()
        await nc.close()
        await asyncio.sleep(1)
        self.assertEqual(100, nc.stats["out_msgs"])
        self.assertEqual(100, nc.stats["out_bytes"])

        endpoint = f"127.0.0.1:{self.server_pool[0].http_port}"
        httpclient = http.client.HTTPConnection(endpoint, timeout=5)
        httpclient.request("GET", "/varz")
        response = httpclient.getresponse()
        varz = json.loads((response.read()).decode())
        self.assertEqual(100, varz["in_msgs"])
        self.assertEqual(100, varz["in_bytes"])

    @async_test
    async def test_publish_rejects_invalid_subject(self):
        nc = NATS()
        await nc.connect()

        # Empty subjects and whitespace/CRLF are rejected client-side.
        for subject in ["", " ", "foo bar", "foo\tbar", "foo\r\nbar", "foo\nbar"]:
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.publish(subject, b"payload")

        # Whitespace/CRLF in the reply subject is rejected too.
        for reply in ["foo bar", "foo\r\nbar"]:
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.publish("foo", b"payload", reply=reply)

        # Token shape and wildcards are left to the server on publish.
        for subject in ["foo.*", "foo.>", ".foo", "foo..bar"]:
            await nc.publish(subject, b"payload")
        await nc.flush()

        await nc.close()

    @async_test
    async def test_request_rejects_invalid_subject(self):
        nc = NATS()
        await nc.connect()

        for subject in ["", "foo bar", "foo\r\nbar"]:
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.request(subject, b"payload", timeout=0.5)
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.request(subject, b"payload", timeout=0.5, old_style=True)

        await nc.close()

    @async_test
    async def test_subscribe_rejects_invalid_subject(self):
        nc = NATS()
        await nc.connect()

        for subject in ["", "foo bar", "foo\r\nbar", ".foo", "foo..bar", "foo.>.bar", "foo.**", "foo.a>"]:
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.subscribe(subject)

        for queue in ["q with space", "q\r\n"]:
            with self.assertRaises(nats.errors.BadSubjectError):
                await nc.subscribe("foo", queue=queue)

        # Standard wildcards are accepted.
        for subject in ["foo.*", "foo.*.bar", "foo.>", "foo.bar.>"]:
            sub = await nc.subscribe(subject)
            await sub.unsubscribe()

        # Queue shape beyond whitespace/CRLF is left to the server.
        for queue in ["workers.east", "q*", "q>"]:
            sub = await nc.subscribe("foo", queue=queue)
            await sub.unsubscribe()
        await nc.flush()

        await nc.close()

    @async_test
    async def test_skip_subject_validation(self):
        nc = NATS()
        await nc.connect(skip_subject_validation=True)

        # Validation is skipped, so nothing is raised before the wire write.
        await nc.publish("foo bar", b"payload")
        sub = await nc.subscribe("foo..bar", queue="q with space")
        await sub.unsubscribe()

        # Empty subjects are still rejected.
        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.publish("", b"payload")
        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.subscribe("")

        await nc.close()

    @async_test
    async def test_rtt(self):
        nc = NATS()
        await nc.connect()
        rtt = await nc.rtt()
        self.assertGreater(rtt, 0)
        await nc.close()

    @async_test
    async def test_flush(self):
        nc = NATS()
        await nc.connect()
        for i in range(0, 10):
            await nc.publish(f"flush.{i}", b"AA")
            await nc.flush()
        self.assertEqual(10, nc.stats["out_msgs"])
        self.assertEqual(20, nc.stats["out_bytes"])
        await nc.close()

    @async_test
    async def test_subscribe(self):
        nc = NATS()
        msgs = []

        async def subscription_handler(msg):
            msgs.append(msg)

        payload = b"hello world"
        await nc.connect()
        sub = await nc.subscribe("foo", cb=subscription_handler)
        await nc.publish("foo", payload)
        await nc.publish("bar", payload)

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.publish("", b"")

        # Validate some of the subjects
        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.subscribe(" ")

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.subscribe(" A ")

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.subscribe("foo", queue=" A ")

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.subscribe("foo", queue=" ")

        # Wait a bit for message to be received.
        await asyncio.sleep(0.2)

        self.assertEqual(1, len(msgs))
        msg = msgs[0]
        self.assertEqual("foo", msg.subject)
        self.assertEqual("", msg.reply)
        self.assertEqual(payload, msg.data)
        self.assertEqual(sub._id, msg.sid)
        self.assertEqual(1, sub._received)
        await nc.close()
        await asyncio.sleep(0.5)

        # After close, the subscription is gone
        with self.assertRaises(KeyError):
            nc._subs[sub._id]

        self.assertEqual(1, nc.stats["in_msgs"])
        self.assertEqual(11, nc.stats["in_bytes"])
        self.assertEqual(2, nc.stats["out_msgs"])
        self.assertEqual(22, nc.stats["out_bytes"])

        endpoint = f"127.0.0.1:{self.server_pool[0].http_port}"
        httpclient = http.client.HTTPConnection(endpoint, timeout=5)
        httpclient.request("GET", "/connz")
        response = httpclient.getresponse()
        connz = json.loads((response.read()).decode())
        self.assertEqual(0, len(connz["connections"]))

    @async_test
    async def test_subscribe_functools_partial(self):
        import functools

        nc = NATS()
        msgs = []
        partial_arg = None

        async def subscription_handler(arg1, msg):
            nonlocal partial_arg
            partial_arg = arg1
            msgs.append(msg)

        partial_sub_handler = functools.partial(subscription_handler, "example")

        payload = b"hello world"
        await nc.connect()

        sid = await nc.subscribe("foo", cb=partial_sub_handler)

        await nc.publish("foo", payload)
        await nc.drain()

        self.assertEqual(1, len(msgs))
        self.assertEqual(partial_arg, "example")
        msg = msgs[0]
        self.assertEqual("foo", msg.subject)
        self.assertEqual("", msg.reply)
        self.assertEqual(payload, msg.data)
        self.assertEqual(sid._id, msg.sid)

    @async_test
    async def test_subscribe_no_echo(self):
        nc = NATS()
        msgs = []

        nc2 = NATS()
        msgs2 = []
        fut = asyncio.Future()

        async def subscription_handler(msg):
            msgs.append(msg)

        async def subscription_handler2(msg):
            msgs2.append(msg)
            if len(msgs2) >= 1 and not fut.done():
                fut.set_result(True)

        await nc.connect(no_echo=True)
        await nc2.connect(no_echo=False)

        sub = await nc.subscribe("foo", cb=subscription_handler)
        sub2 = await nc2.subscribe("foo", cb=subscription_handler2)
        await nc.flush()
        await nc2.flush()

        payload = b"hello world"
        for i in range(0, 10):
            await nc.publish("foo", payload)
            await asyncio.sleep(0.1)
        await nc.flush()

        # Wait a bit for message to be received.
        await asyncio.wait_for(fut, 5)

        self.assertEqual(0, len(msgs))
        self.assertEqual(10, len(msgs2))
        self.assertEqual(0, sub._received)
        self.assertEqual(10, sub2._received)
        await nc.close()
        await nc2.close()

        self.assertEqual(0, nc.stats["in_msgs"])
        self.assertEqual(0, nc.stats["in_bytes"])
        self.assertEqual(10, nc.stats["out_msgs"])
        self.assertEqual(110, nc.stats["out_bytes"])

        self.assertEqual(10, nc2.stats["in_msgs"])
        self.assertEqual(110, nc2.stats["in_bytes"])
        self.assertEqual(0, nc2.stats["out_msgs"])
        self.assertEqual(0, nc2.stats["out_bytes"])

    @async_test
    async def test_invalid_subscribe_error(self):
        msgs = []
        done = asyncio.Future()
        nc = None

        async def err_cb(err):
            print("ERROR: ", err)

        async def closed_cb():
            if not done.done():
                done.set_result(nc.last_error)

        # Skip client-side validation so the invalid subject reaches the server.
        nc = await nats.connect(closed_cb=closed_cb, error_cb=err_cb, skip_subject_validation=True)
        sub = await nc.subscribe("foo.")
        res = await asyncio.wait_for(done, 1)
        nats_error = done.result()

        self.assertEqual(type(nats_error), nats.errors.Error)
        self.assertEqual(str(nats_error), "nats: invalid subject")
        if not nc.is_closed:
            await nc.close()

    @async_test
    async def test_subscribe_callback(self):
        nc = NATS()
        msgs = []

        async def subscription_handler(msg):
            if msg.subject == "tests.1":
                await asyncio.sleep(0.5)
            if msg.subject == "tests.3":
                await asyncio.sleep(0.2)
            msgs.append(msg)

        await nc.connect()
        await nc.subscribe("tests.>", cb=subscription_handler)

        for i in range(0, 5):
            await nc.publish(f"tests.{i}", b"bar")

        # Wait a bit for messages to be received.
        await asyncio.sleep(1)
        self.assertEqual(5, len(msgs))
        self.assertEqual("tests.1", msgs[1].subject)
        self.assertEqual("tests.3", msgs[3].subject)
        await nc.close()

    @async_test
    async def test_subscribe_iterate(self):
        nc = NATS()
        msgs = []
        fut = asyncio.Future()

        async def iterator_func(sub):
            async for msg in sub.messages:
                msgs.append(msg)
            fut.set_result(None)

        await nc.connect()
        sub = await nc.subscribe("tests.>")

        self.assertFalse(sub._message_iterator._unsubscribed_future.done())
        asyncio.ensure_future(iterator_func(sub))
        self.assertFalse(sub._message_iterator._unsubscribed_future.done())

        for i in range(0, 5):
            await nc.publish(f"tests.{i}", b"bar")

        await asyncio.sleep(0)
        await asyncio.wait_for(sub.drain(), 1)

        await asyncio.wait_for(fut, 1)
        self.assertEqual(5, len(msgs))
        self.assertEqual("tests.1", msgs[1].subject)
        self.assertEqual("tests.3", msgs[3].subject)
        self.assertEqual(0, sub.pending_bytes)
        await nc.close()

        # Confirm that iterator is done.
        self.assertTrue(sub._message_iterator._unsubscribed_future.done())

    @async_test
    async def test_subscribe_iterate_unsub_comprehension(self):
        nc = NATS()
        msgs = []

        await nc.connect()

        # Make subscription that only expects a couple of messages.
        sub = await nc.subscribe("tests.>")
        await sub.unsubscribe(limit=2)
        await nc.flush()

        for i in range(0, 5):
            await nc.publish(f"tests.{i}", b"bar")

        # It should unblock once the auto unsubscribe limit is hit.
        msgs = [msg async for msg in sub.messages]

        self.assertEqual(2, len(msgs))
        self.assertEqual("tests.0", msgs[0].subject)
        self.assertEqual("tests.1", msgs[1].subject)
        await nc.drain()

    @async_test
    async def test_subscribe_iterate_unsub(self):
        nc = NATS()
        msgs = []

        await nc.connect()

        # Make subscription that only expects a couple of messages.
        sub = await nc.subscribe("tests.>")
        await sub.unsubscribe(limit=2)
        await nc.flush()

        for i in range(0, 5):
            await nc.publish(f"tests.{i}", b"bar")

        # A couple of messages would be received then this will unblock.
        msgs = []
        async for msg in sub.messages:
            msgs.append(msg)

            if len(msgs) == 2:
                await sub.unsubscribe()

        self.assertEqual(2, len(msgs))
        self.assertEqual("tests.0", msgs[0].subject)
        self.assertEqual("tests.1", msgs[1].subject)
        await nc.drain()

    @async_test
    async def test_subscribe_auto_unsub(self):
        nc = await nats.connect()
        msgs = []

        async def handler(msg):
            msgs.append(msg)

        sub = await nc.subscribe("tests.>", cb=handler)
        await sub.unsubscribe(limit=2)
        await nc.flush()

        for i in range(0, 5):
            await nc.publish(f"tests.{i}", b"bar")

        await asyncio.sleep(1)
        self.assertEqual(2, len(msgs))
        await nc.drain()

    @async_test
    async def test_subscribe_auto_unsub_processes_queued_messages(self):
        nc = await nats.connect()
        first_started = asyncio.Event()
        finish_first = asyncio.Event()
        received = []

        async def handler(msg):
            if msg.data == b"first":
                first_started.set()
                await finish_first.wait()
            else:
                await asyncio.sleep(0)
            received.append(msg.data)

        try:
            sub = await nc.subscribe("tests.queued", cb=handler)
            await sub.unsubscribe(limit=2)
            await nc.flush()
            await nc.publish("tests.queued", b"first")
            await nc.publish("tests.queued", b"second")
            await nc.flush()
            await asyncio.wait_for(first_started.wait(), 1)

            async def second_is_queued():
                while sub.pending_msgs == 0:
                    await asyncio.sleep(0)

            await asyncio.wait_for(second_is_queued(), 1)
            self.assertEqual(1, sub.pending_msgs)

            finish_first.set()
            task = sub._wait_for_msgs_task
            assert task is not None
            await asyncio.wait_for(task, 1)
            self.assertEqual([b"first", b"second"], received)
            self.assertEqual(0, sub.pending_msgs)
        finally:
            finish_first.set()
            await nc.close()

    @async_test
    async def test_subscribe_iterate_next_msg(self):
        nc = NATS()
        msgs = []

        await nc.connect()

        # Make subscription that only expects a couple of messages.
        sub = await nc.subscribe("tests.>")
        await nc.flush()

        # Async generator to consume messages.
        async def stream():
            async for msg in sub.messages:
                yield msg

        # Wrapper for async generator to be able to use await syntax.
        async def next_msg():
            async for msg in stream():
                return msg

        for i in range(0, 2):
            await nc.publish(f"tests.{i}", b"bar")

        # A couple of messages would be received then this will unblock.
        msg = await next_msg()
        self.assertEqual("tests.0", msg.subject)

        msg = await next_msg()
        self.assertEqual("tests.1", msg.subject)

        fut = next_msg()
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(fut, 0.5)

        await nc.publish("tests.2", b"bar")
        await nc.flush()

        # FIXME: this test is flaky
        await asyncio.sleep(1.0)

        msg = await next_msg()
        self.assertEqual("tests.2", msg.subject)

        # FIXME: Seems draining is blocking unless unsubscribe called
        await sub.unsubscribe()
        await nc.drain()

    @async_test
    async def test_subscribe_next_msg(self):
        nc = await nats.connect()

        # Make subscription that only expects a couple of messages.
        sub = await nc.subscribe("tests.>")
        await nc.flush()

        for i in range(0, 2):
            await nc.publish(f"tests.{i}", b"bar")
            await nc.flush()

        # A couple of messages would be received then this will unblock.
        await asyncio.sleep(1)
        assert sub.pending_msgs == 2
        assert sub.pending_bytes == 6
        msg = await sub.next_msg()
        self.assertEqual("tests.0", msg.subject)

        assert sub.pending_msgs == 1
        assert sub.pending_bytes == 3

        msg = await sub.next_msg()
        self.assertEqual("tests.1", msg.subject)

        assert sub.pending_msgs == 0
        assert sub.pending_bytes == 0

        # Nothing retrieved this time.
        with self.assertRaises(nats.errors.TimeoutError):
            await sub.next_msg(timeout=0.5)

        # Send again a couple of messages.
        await nc.publish("tests.2", b"bar")
        await nc.publish("tests.3", b"bar")
        await nc.flush()
        msg = await sub.next_msg()
        self.assertEqual("tests.2", msg.subject)

        msg = await sub.next_msg()
        self.assertEqual("tests.3", msg.subject)

        # Wait for another message, the future should not linger
        # after the cancellation.
        future = sub.next_msg(timeout=2)
        task = asyncio.create_task(asyncio.wait_for(future, timeout=2))
        await nc.close()

        # Unblocked pending calls get a connection closed errors now.
        start = time.time()
        with self.assertRaises(nats.errors.ConnectionClosedError):
            await task
        end = time.time()
        assert (end - start) < 0.5

    @async_test
    async def test_subscribe_next_msg_custom_limits(self):
        errors = []

        async def error_cb(err):
            errors.append(err)

        nc = await nats.connect(error_cb=error_cb)
        sub = await nc.subscribe(
            "tests.>",
            pending_msgs_limit=5,
            pending_bytes_limit=-1,
        )
        await nc.flush()

        for i in range(0, 6):
            await nc.publish(f"tests.{i}", b"bar")
            await nc.flush()

        # A couple of messages would be received then this will unblock.
        await asyncio.sleep(1)

        # There should be one slow consumer error
        assert len(errors) == 1
        assert type(errors[0]) is nats.errors.SlowConsumerError

        assert sub.pending_msgs == 5
        assert sub.pending_bytes == 15
        msg = await sub.next_msg()
        self.assertEqual("tests.0", msg.subject)
        assert sub.pending_msgs == 4
        assert sub.pending_bytes == 12

        for i in range(0, sub.pending_msgs):
            await sub.next_msg()
        assert sub.pending_msgs == 0
        assert sub.pending_bytes == 0
        await nc.close()

    @async_test
    async def test_subscribe_next_msg_with_cb_not_supported(self):
        nc = await nats.connect()

        async def handler(msg):
            await msg.respond(b"OK")

        sub = await nc.subscribe("foo", cb=handler)
        await nc.flush()

        for i in range(0, 2):
            await nc.publish(f"tests.{i}", b"bar")
            await nc.flush()

        with self.assertRaises(nats.errors.Error):
            await sub.next_msg()

        await nc.close()

    @async_test
    async def test_subscribe_without_coroutine_unsupported(self):
        nc = NATS()
        msgs = []

        def subscription_handler(msg):
            if msg.subject == "tests.1":
                time.sleep(0.5)
            if msg.subject == "tests.3":
                time.sleep(0.2)
            msgs.append(msg)

        await nc.connect()

        with self.assertRaises(nats.errors.Error):
            await nc.subscribe("tests.>", cb=subscription_handler)
        await nc.close()

    @async_test
    async def test_subscribe_iterator_cancellation_no_lost_message(self):
        nc = await nats.connect()

        sub = await nc.subscribe("tests.>")
        await nc.flush()
        receive_message_ready = asyncio.Event()
        received_message_in_task = None

        async def receive_message():
            nonlocal received_message_in_task
            receive_message_ready.set()
            async for received_message_in_task in sub.messages:
                break

        receive_task = asyncio.create_task(receive_message())
        await receive_message_ready.wait()
        receive_task.cancel()
        await nc.publish("tests.1", b"foo")

        received_message = None

        async def first_message():
            async for msg in sub.messages:
                return msg

        try:
            received_message = await asyncio.wait_for(first_message(), timeout=0.5)
        except asyncio.TimeoutError:
            pass

        assert received_message_in_task is None
        assert received_message is not None

        await nc.close()

    @async_test
    async def test_unsubscribe(self):
        nc = NATS()
        msgs = []

        async def subscription_handler(msg):
            msgs.append(msg)

        await nc.connect()
        sub = await nc.subscribe("foo", cb=subscription_handler)
        await nc.publish("foo", b"A")
        await nc.publish("foo", b"B")

        # Wait a bit to receive the messages
        await asyncio.sleep(0.5)
        self.assertEqual(2, len(msgs))
        await sub.unsubscribe()
        await nc.publish("foo", b"C")
        await nc.publish("foo", b"D")

        # Ordering should be preserved in these at least
        self.assertEqual(b"A", msgs[0].data)
        self.assertEqual(b"B", msgs[1].data)

        # Should not exist by now
        with self.assertRaises(KeyError):
            nc._subs[sub._id].received

        await asyncio.sleep(1)
        endpoint = f"127.0.0.1:{self.server_pool[0].http_port}"
        httpclient = http.client.HTTPConnection(endpoint, timeout=5)
        httpclient.request("GET", "/connz")
        response = httpclient.getresponse()
        connz = json.loads((response.read()).decode())
        self.assertEqual(1, len(connz["connections"]))
        self.assertEqual(0, connz["connections"][0]["subscriptions"])
        self.assertEqual(4, connz["connections"][0]["in_msgs"])
        self.assertEqual(4, connz["connections"][0]["in_bytes"])
        self.assertEqual(2, connz["connections"][0]["out_msgs"])
        self.assertEqual(2, connz["connections"][0]["out_bytes"])

        await nc.close()
        self.assertEqual(2, nc.stats["in_msgs"])
        self.assertEqual(2, nc.stats["in_bytes"])
        self.assertEqual(4, nc.stats["out_msgs"])
        self.assertEqual(4, nc.stats["out_bytes"])

    @async_test
    async def test_old_style_request(self):
        nc = NATS()
        msgs = []
        counter = 0

        async def worker_handler(msg):
            nonlocal counter
            counter += 1
            msgs.append(msg)
            await nc.publish(msg.reply, f"Reply:{counter}".encode())

        async def slow_worker_handler(msg):
            await asyncio.sleep(0.5)
            await nc.publish(msg.reply, b"timeout by now...")

        await nc.connect()
        await nc.subscribe("help", cb=worker_handler)
        await nc.subscribe("slow.help", cb=slow_worker_handler)

        response = await nc.request("help", b"please", timeout=1, old_style=True)
        self.assertEqual(b"Reply:1", response.data)
        response = await nc.request("help", b"please", timeout=1, old_style=True)
        self.assertEqual(b"Reply:2", response.data)

        with self.assertRaises(nats.errors.TimeoutError):
            msg = await nc.request("slow.help", b"please", timeout=0.1, old_style=True)

        with self.assertRaises(nats.errors.NoRespondersError):
            await nc.request("nowhere", b"please", timeout=0.1, old_style=True)

        await asyncio.sleep(1)
        await nc.close()

    @async_test
    async def test_old_style_requests_interrupted_by_close(self):
        nc = NATS()
        received = []
        requests_received = asyncio.Event()
        requests = []

        async def no_reply(msg):
            received.append(msg)
            if len(received) == 3:
                requests_received.set()

        await nc.connect()
        try:
            await nc.subscribe("old.request.close", cb=no_reply)
            await nc.flush()
            requests = [
                asyncio.create_task(nc.request("old.request.close", b"please", timeout=30, old_style=True))
                for _ in range(3)
            ]
            await asyncio.wait_for(requests_received.wait(), 1)
            self.assertTrue(all(not task.done() for task in requests))

            await nc.close()

            # A long request timeout must not delay connection shutdown.
            results = await asyncio.wait_for(asyncio.gather(*requests, return_exceptions=True), 1)
            for result in results:
                self.assertIsInstance(result, nats.errors.ConnectionClosedError)
            self.assertEqual({}, nc._subs)
        finally:
            for task in requests:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*requests, return_exceptions=True)
            await nc.close()

    @async_test
    async def test_old_style_request_cancelled_before_close(self):
        nc = NATS()
        request_received = asyncio.Event()
        request = None

        async def no_reply(msg):
            request_received.set()

        await nc.connect()
        try:
            await nc.subscribe("old.request.cancel", cb=no_reply)
            await nc.flush()
            request = asyncio.create_task(nc.request("old.request.cancel", b"please", timeout=30, old_style=True))
            await asyncio.wait_for(request_received.wait(), 1)
            request.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await request

            # Cancelled request futures can still be in the subscription map.
            futures = [sub._future for sub in nc._subs.values() if sub._future is not None]
            self.assertEqual(1, len(futures))
            self.assertTrue(futures[0].cancelled())
            await nc.close()
            self.assertTrue(nc.is_closed)
            self.assertEqual({}, nc._subs)
        finally:
            if request is not None:
                if not request.done():
                    request.cancel()
                await asyncio.gather(request, return_exceptions=True)
            await nc.close()

    @async_test
    async def test_new_style_request(self):
        nc = NATS()
        msgs = []
        counter = 0

        async def worker_handler(msg):
            nonlocal counter
            counter += 1
            msgs.append(msg)
            await nc.publish(msg.reply, f"Reply:{counter}".encode())

        async def slow_worker_handler(msg):
            await asyncio.sleep(0.5)
            await nc.publish(msg.reply, b"timeout by now...")

        errs = []

        async def err_cb(err):
            errs.append(err)

        await nc.connect(error_cb=err_cb)
        await nc.subscribe("help", cb=worker_handler)
        await nc.subscribe("slow.help", cb=slow_worker_handler)

        response = await nc.request("help", b"please", timeout=1)
        self.assertEqual(b"Reply:1", response.data)
        response = await nc.request("help", b"please", timeout=1)
        self.assertEqual(b"Reply:2", response.data)

        with self.assertRaises(nats.errors.TimeoutError):
            await nc.request("slow.help", b"please", timeout=0.1)
        await asyncio.sleep(1)
        assert len(errs) == 0
        await nc.close()

    @async_test
    async def test_requests_gather(self):
        nc = await nats.connect()

        async def worker_handler(msg):
            await msg.respond(b"OK")

        await nc.subscribe("foo.*", cb=worker_handler)

        await nc.request("foo.A", b"")

        msgs = await asyncio.gather(
            nc.request("foo.B", b""),
            nc.request("foo.C", b""),
            nc.request("foo.D", b""),
            nc.request("foo.E", b""),
            nc.request("foo.F", b""),
        )
        self.assertEqual(len(msgs), 5)

        await nc.close()

    @async_test
    async def test_custom_inbox_prefix(self):
        nc = NATS()

        async def worker_handler(msg):
            self.assertTrue(msg.reply.startswith("bar."))
            await msg.respond(b"OK")

        await nc.connect(inbox_prefix="bar")
        await nc.subscribe("foo", cb=worker_handler)
        await nc.request("foo", b"")
        await nc.close()

    @async_test
    async def test_msg_respond(self):
        nc = NATS()
        msgs = []

        async def cb1(msg):
            await msg.respond(b"bar")

        async def cb2(msg):
            msgs.append(msg)

        await nc.connect()
        await nc.subscribe("subj1", cb=cb1)
        await nc.subscribe("subj2", cb=cb2)
        await nc.publish("subj1", b"foo", reply="subj2")

        await asyncio.sleep(1)
        self.assertEqual(1, len(msgs))
        await nc.close()

    @async_test
    async def test_authentication_expired_uses_reconnect_path(self):
        nc = NATS()
        processed_errors: List[Exception] = []
        closed_statuses: List[int] = []

        async def process_op_err(error: Exception) -> None:
            processed_errors.append(error)

        async def close(status: int, do_cbs: bool = True) -> None:
            closed_statuses.append(status)

        nc._process_op_err = process_op_err
        nc._close = close

        await nc._process_err("'user authentication expired'")

        self.assertEqual(1, len(processed_errors))
        self.assertIsInstance(processed_errors[0], nats.errors.AuthenticationExpiredError)
        self.assertEqual("nats: authentication expired", str(processed_errors[0]))
        self.assertEqual([], closed_statuses)

    @async_test
    async def test_pending_data_size_tracking(self):
        nc = NATS()
        await nc.connect()
        largest_pending_data_size = 0
        for i in range(0, 100):
            await nc.publish("example", b"A" * 100000)
            if nc.pending_data_size > 0:
                largest_pending_data_size = nc.pending_data_size
        self.assertTrue(largest_pending_data_size > 0)
        await nc.close()

    @async_test
    async def test_close(self):
        nc = NATS()

        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        async def err_cb(e):
            nonlocal err_count
            err_count += 1

        options = {
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "error_cb": err_cb,
        }

        await nc.connect(**options)
        await nc.close()

        with self.assertRaises(nats.errors.ConnectionClosedError):
            await nc.publish("foo", b"A")

        with self.assertRaises(nats.errors.ConnectionClosedError):
            await nc.subscribe("bar", "workers")

        with self.assertRaises(nats.errors.ConnectionClosedError):
            await nc.publish("bar", b"B", reply="inbox")

        with self.assertRaises(nats.errors.ConnectionClosedError):
            await nc.flush()

        self.assertEqual(1, closed_count)
        self.assertEqual(1, disconnected_count)
        self.assertEqual(0, reconnected_count)
        self.assertEqual(0, err_count)

    @async_test
    async def test_disconnected_cb_sees_disconnect_error_when_reconnecting(self):
        nc = NATS()
        disconnected = asyncio.Event()
        seen = {}

        async def disconnected_cb():
            seen["last_error"] = nc.last_error
            disconnected.set()

        async def error_cb(e):
            pass

        await nc.connect(
            disconnected_cb=disconnected_cb,
            error_cb=error_cb,
            allow_reconnect=True,
            max_reconnect_attempts=1,
            reconnect_time_wait=0.1,
        )
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(disconnected.wait(), timeout=5)

        self.assertIsInstance(seen["last_error"], (nats.errors.UnexpectedEOF, OSError))
        await nc.close()

    @async_test
    async def test_disconnected_cb_sees_no_error_on_force_reconnect(self):
        nc = NATS()
        disconnected = asyncio.Event()
        reconnected = asyncio.Event()
        seen = {}

        async def disconnected_cb():
            seen["last_error"] = nc.last_error
            disconnected.set()

        async def reconnected_cb():
            reconnected.set()

        await nc.connect(
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )
        await nc.force_reconnect()
        await asyncio.wait_for(disconnected.wait(), timeout=5)
        await asyncio.wait_for(reconnected.wait(), timeout=5)

        self.assertIsNone(seen["last_error"])
        self.assertIsNone(nc.last_error)
        await nc.close()

    @async_test
    async def test_callback_exception_does_not_break_close(self):
        """
        When a user callback raises an exception, the client should
        log the error and continue rather than breaking the close flow.
        See https://github.com/nats-io/nats.py/issues/204
        """
        nc = NATS()
        callback_calls = []

        async def bad_disconnected_cb():
            callback_calls.append("disconnected")
            raise RuntimeError("broken disconnected callback")

        async def bad_closed_cb():
            callback_calls.append("closed")
            raise RuntimeError("broken closed callback")

        await nc.connect(
            disconnected_cb=bad_disconnected_cb,
            closed_cb=bad_closed_cb,
        )

        # close() should complete without raising despite broken callbacks.
        with self.assertLogs("nats.aio.client", level="ERROR") as logs:
            await nc.close()

        self.assertTrue(nc.is_closed)
        self.assertEqual(callback_calls, ["disconnected", "closed"])
        self.assertIn("nats: error in disconnected callback", "\n".join(logs.output))
        self.assertIn("nats: error in closed callback", "\n".join(logs.output))

    @async_test
    async def test_error_callback_exception_does_not_break_process_err(self):
        """
        When the error callback itself raises, the client should log
        and finish processing the server error.
        See https://github.com/nats-io/nats.py/issues/204
        """
        nc = NATS()
        error_cb_calls = 0

        async def bad_error_cb(e):
            nonlocal error_cb_calls
            error_cb_calls += 1
            raise RuntimeError("broken error callback")

        await nc.connect(error_cb=bad_error_cb)

        # Trigger an error callback via a permissions violation error message.
        # This should not raise even though the error_cb throws.
        with self.assertLogs("nats.aio.client", level="ERROR") as logs:
            await nc._process_err('permissions violation for subscription to "test"')

        self.assertEqual(error_cb_calls, 1)
        self.assertIn("nats: error in error callback", "\n".join(logs.output))

        await nc.close()

    @async_test
    async def test_flush_and_close_after_task_cancellation(self):
        """
        Simulate what Python < 3.11 does on CTRL-C: cancel all running tasks.
        After external cancellation of internal tasks, flush() and close()
        should not hang.
        See https://github.com/nats-io/nats.py/issues/287
        """
        nc = NATS()
        await nc.connect()
        await nc.flush()

        # Cancel internal tasks to simulate Python < 3.11 SIGINT behavior.
        for task in [nc._reading_task, nc._flusher_task, nc._ping_interval_task]:
            if task and not task.done():
                task.cancel()

        # Let the cancellations propagate.
        await asyncio.sleep(0.5)

        # flush() should not hang even though the flusher and read loop are dead.
        try:
            await asyncio.wait_for(nc.flush(), timeout=2)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            self.fail("flush() should not hang after internal tasks are cancelled")

        # close() should not hang either.
        try:
            await asyncio.wait_for(nc.close(), timeout=2)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            self.fail("close() should not hang after internal tasks are cancelled")

    @async_test
    async def test_pong_after_flush_cancelled_keeps_read_loop_alive(self):
        """
        A flush() cancelled by its caller while awaiting the PONG leaves its
        future in _pongs. The PONG arriving afterwards must not kill the read loop.
        """
        nc = NATS()
        await nc.connect()
        msgs = []

        async def cb(msg):
            msgs.append(msg)

        await nc.subscribe("foo", cb=cb)
        await nc.flush()

        # Cancel after the PING has been sent but before the PONG is processed.
        task = asyncio.create_task(nc.flush())
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.1)

        self.assertFalse(nc._reading_task.done())
        await nc.publish("foo", b"bar")
        await nc.flush(timeout=1)
        await asyncio.sleep(0.1)
        self.assertEqual(1, len(msgs))
        await nc.close()

    @async_test
    async def test_pong_after_flush_timeout_keeps_read_loop_alive(self):
        """
        A flush() that times out cancels its future but leaves it in _pongs.
        The late PONG must not kill the read loop, and later flushes must
        still be matched to their own PONGs.
        """
        nc = NATS()
        await nc.connect()
        msgs = []

        async def cb(msg):
            msgs.append(msg)

        await nc.subscribe("foo", cb=cb)
        await nc.flush()

        # Same as flush() on timeout: PING sent, future cancelled, PONG arrives later.
        future = asyncio.get_running_loop().create_future()
        await nc._send_ping(future)
        future.cancel()
        await asyncio.sleep(0.1)

        self.assertFalse(nc._reading_task.done())
        self.assertEqual(0, len(nc._pongs))
        await nc.publish("foo", b"bar")
        await nc.flush(timeout=1)
        await asyncio.sleep(0.1)
        self.assertEqual(1, len(msgs))
        await nc.close()

    @async_test
    async def test_connect_after_close(self):
        nc = await nats.connect()
        with self.assertRaises(nats.errors.NoRespondersError):
            await nc.request("missing", timeout=0.01)
        await nc.close()
        await nc.connect()
        # If connect does not work, a TimeoutError will be thrown instead of a NoRespondersError
        with self.assertRaises(nats.errors.NoRespondersError):
            await nc.request("missing", timeout=0.01)
        await nc.close()

    @async_test
    async def test_pending_data_size_flush_on_close(self):
        nc = NATS()

        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        options = {
            "dont_randomize": True,
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "reconnect_time_wait": 0.01,
        }
        await nc.connect(**options)

        total_received = 0
        future = asyncio.Future()

        async def receiver_cb(msg):
            nonlocal total_received
            total_received += 1
            if total_received == 200:
                future.set_result(True)

        # Extra connection which should be receiving all the messages
        nc2 = NATS()
        await nc2.connect(**options)
        await nc2.subscribe("example.*", cb=receiver_cb)
        await nc2.flush()

        for i in range(0, 200):
            await nc.publish(f"example.{i}", b"A" * 20)

        # All pending messages should have been emitted to the server
        # by the first connection at this point.
        await nc.close()

        # Wait for the server to flush all the messages back to the receiving client
        await asyncio.wait_for(future, 1)
        await nc2.close()
        self.assertEqual(total_received, 200)

    @async_test
    async def test_error_callback_exception_does_not_break_subscription(self):
        """
        When both the message handler and error callback raise,
        the subscription task should continue processing messages.
        See https://github.com/nats-io/nats.py/issues/287
        """
        nc = NATS()
        handler_calls = 0
        handled_twice = asyncio.Event()

        async def bad_handler(msg):
            nonlocal handler_calls
            handler_calls += 1
            if handler_calls == 2:
                handled_twice.set()
            raise RuntimeError("bad handler")

        async def bad_error_cb(e):
            raise RuntimeError("bad error callback")

        await nc.connect(error_cb=bad_error_cb)
        sub = await nc.subscribe("test", cb=bad_handler)
        with self.assertLogs("nats.aio.client", level="ERROR") as logs:
            await nc.publish("test", b"hello")
            await nc.publish("test", b"world")
            await nc.flush()
            await asyncio.wait_for(handled_twice.wait(), timeout=1)

        self.assertEqual(handler_calls, 2)
        self.assertFalse(sub._wait_for_msgs_task.done())
        self.assertIn("nats: error in error callback", "\n".join(logs.output))

        await nc.close()

    @async_test
    async def test_publish_max_payload_includes_headers(self):
        nc = await nats.connect()
        sub = await nc.subscribe("foo")
        headers = {"X-Trace": "abc"}
        header_size = len(b"NATS/1.0\r\nX-Trace: abc\r\n\r\n")

        # The headers do not fit anymore, the server would close the connection.
        with self.assertRaises(nats.errors.MaxPayloadError):
            await nc.publish("foo", b"A" * (nc.max_payload - header_size + 1), headers=headers)

        largest = b"A" * (nc.max_payload - header_size)
        await nc.publish("foo", largest, headers=headers)
        msg = await sub.next_msg(timeout=2)
        self.assertEqual(msg.data, largest)
        self.assertEqual(msg.headers, headers)
        self.assertTrue(nc.is_connected)

        await nc.close()

    @async_test
    async def test_publish_while_disconnected_counts_headers_as_pending(self):
        nc = NATS()
        nc._max_pending_size = 1024

        with self.assertRaises(nats.errors.OutboundBufferLimitError):
            await nc.publish("foo", b"hi", headers={"X-Trace": "A" * 1024})
        self.assertEqual(nc.pending_data_size, 0)

        await nc.publish("foo", b"hi", headers={"X-Trace": "abc"})
        self.assertGreater(nc.pending_data_size, 0)


class ClientReconnectTest(MultiServerAuthTestCase):
    @async_test
    async def test_connect_with_auth(self):
        nc = NATS()

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ]
        }
        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertIn("max_payload", nc._server_info)
        self.assertEqual(nc._server_info["max_payload"], nc._max_payload)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_module_connect_with_auth(self):
        nc = await nats.connect("nats://foo:bar@127.0.0.1:4223")
        self.assertTrue(nc.is_connected)
        await nc.drain()
        self.assertTrue(nc.is_closed)

    @async_test
    async def test_module_connect_with_options(self):
        nc = await nats.connect("nats://127.0.0.1:4223", user="foo", password="bar")
        self.assertTrue(nc.is_connected)
        await nc.drain()
        self.assertTrue(nc.is_closed)

    @async_test
    async def test_connect_with_user_password_callback(self):
        user_calls = 0
        password_calls = 0

        def get_user():
            nonlocal user_calls
            user_calls += 1
            return "foo"

        def get_password():
            nonlocal password_calls
            password_calls += 1
            return "bar"

        nc = NATS()
        await nc.connect(
            servers=["nats://127.0.0.1:4223"],
            user=get_user,
            password=get_password,
            allow_reconnect=False,
        )
        self.assertTrue(nc.is_connected)
        self.assertEqual(1, user_calls)
        self.assertEqual(1, password_calls)
        await nc.close()

    @async_test
    async def test_reconnect_with_user_password_callback(self):
        nc = NATS()

        user_calls = 0
        password_calls = 0

        # server_pool[0] (4223) expects foo/bar; server_pool[1] (4224) expects hoge/fuga.
        def get_user():
            nonlocal user_calls
            user_calls += 1
            return "foo" if user_calls == 1 else "hoge"

        def get_password():
            nonlocal password_calls
            password_calls += 1
            return "bar" if password_calls == 1 else "fuga"

        reconnected_count = 0

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        await nc.connect(
            servers=[
                "nats://127.0.0.1:4223",
                "nats://127.0.0.1:4224",
            ],
            user=get_user,
            password=get_password,
            reconnected_cb=reconnected_cb,
            dont_randomize=True,
        )
        self.assertTrue(nc.is_connected)
        self.assertEqual(1, user_calls)
        self.assertEqual(1, password_calls)

        # Trigger a reconnect; the callable must be invoked again to produce the
        # credentials for the second server.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.sleep(1)

        self.assertTrue(nc.is_connected)
        self.assertEqual(1, reconnected_count)
        self.assertEqual(2, user_calls)
        self.assertEqual(2, password_calls)

        await nc.close()

    @async_test
    async def test_connect_with_failed_auth(self):
        errors = []

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        nc = NATS()

        options = {
            "reconnect_time_wait": 0.2,
            "servers": [
                "nats://hello:world@127.0.0.1:4223",
            ],
            "max_reconnect_attempts": 3,
            "error_cb": err_cb,
        }
        try:
            await nc.connect(**options)
        except:
            pass

        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc._server_info["auth_required"])
        self.assertFalse(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertEqual(0, nc.stats["reconnects"])
        self.assertTrue(len(errors) > 0)

    @async_test
    async def test_module_connect_with_failed_auth(self):
        errors = []

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "reconnect_time_wait": 0.2,
            "servers": [
                "nats://hello:world@127.0.0.1:4223",
            ],
            "max_reconnect_attempts": 3,
            "error_cb": err_cb,
        }
        with self.assertRaises(nats.errors.NoServersError):
            await nats.connect(**options)
        self.assertTrue(len(errors) >= 3)

    @async_test
    async def test_infinite_reconnect(self):
        nc = NATS()

        disconnected_count = 0
        errors = []

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "dont_randomize": True,
            "reconnect_time_wait": 0.5,
            "disconnected_cb": disconnected_cb,
            "error_cb": err_cb,
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "max_reconnect_attempts": -1,
        }

        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc._server_info["auth_required"])
        self.assertTrue(nc.is_connected)

        # Stop all servers so that there aren't any available to reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].stop)
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.2)
            await asyncio.sleep(0)

        self.assertTrue(len(errors) > 0)
        self.assertFalse(nc.is_connected)
        # self.assertEqual(ConnectionRefusedError, type(nc.last_error))

        # Restart one of the servers and confirm we are reconnected
        # even after many tries from small reconnect_time_wait.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].start)
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.2)
            await asyncio.sleep(0)

        # Many attempts but only at most 2 reconnects would have occurred,
        # in case it was able to reconnect to another server while it was
        # shutting down.
        self.assertTrue(nc.stats["reconnects"] >= 1)

        # Wrap off and disconnect
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertEqual(ConnectionRefusedError, type(nc.last_error))

    @async_test
    async def test_failed_reconnect_removes_servers(self):
        nc = NATS()

        disconnected_count = 0
        errors = []
        closed_future = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def closed_cb():
            nonlocal closed_future
            closed_future.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "dont_randomize": True,
            "reconnect_time_wait": 0.5,
            "disconnected_cb": disconnected_cb,
            "error_cb": err_cb,
            "closed_cb": closed_cb,
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
                "nats://hello:world@127.0.0.1:4225",
            ],
            "max_reconnect_attempts": 3,
            "dont_randomize": True,
        }

        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc._server_info["auth_required"])
        self.assertTrue(nc.is_connected)

        # Check number of nodes in the server pool.
        self.assertEqual(3, len(nc._server_pool))

        # Stop all servers so that there aren't any available to reconnect
        # then start one of them again.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].stop)
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.1)
            await asyncio.sleep(0)

        self.assertTrue(len(errors) > 0)
        self.assertFalse(nc.is_connected)
        self.assertEqual(3, len(nc._server_pool))
        self.assertEqual(ConnectionRefusedError, type(nc.last_error))

        # Restart one of the servers and confirm we are reconnected
        # even after many tries from small reconnect_time_wait.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].start)
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.1)
            await asyncio.sleep(0)

        # Stop the server once again
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].stop)
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.1)
            await asyncio.sleep(0)

        # Only reconnected successfully once to the same server.
        self.assertTrue(nc.stats["reconnects"] == 1)
        self.assertEqual(1, len(nc._server_pool))

        # await nc.close()
        if not closed_future.done():
            await asyncio.wait_for(closed_future, 2)

        self.assertEqual(0, len(nc._server_pool))
        self.assertTrue(nc.is_closed)
        self.assertEqual(nats.errors.NoServersError, type(nc.last_error))

    @async_test
    async def test_closing_tasks(self):
        disconnected_count = 0
        errors = []
        closed_future = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def closed_cb():
            nonlocal closed_future
            closed_future.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "dont_randomize": True,
            "reconnect_time_wait": 0.5,
            "disconnected_cb": disconnected_cb,
            "error_cb": err_cb,
            "closed_cb": closed_cb,
            "max_reconnect_attempts": 3,
            "dont_randomize": True,
        }

        nc = await nats.connect("nats://foo:bar@127.0.0.1:4223", **options)
        self.assertTrue(nc.is_connected)

        # Do a sudden close and wrap up test.
        await nc.close()

        # There should be only a couple of tasks remaining related
        # to the handling of the currently running test.
        expected_tasks = 2
        pending_tasks_count = 0
        for task in asyncio.all_tasks():
            if not task.done():
                pending_tasks_count += 1
        self.assertTrue(pending_tasks_count <= expected_tasks)

    @async_test
    async def test_pending_data_size_flush_reconnect(self):
        nc = NATS()

        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "reconnect_time_wait": 0.01,
        }
        await nc.connect(**options)
        largest_pending_data_size = 0
        post_flush_pending_data = None
        done_once = False

        async def cb(msg):
            pass

        await nc.subscribe("example.*", cb=cb)

        for i in range(0, 200):
            await nc.publish(f"example.{i}", b"A" * 20)
            if nc.pending_data_size > 0:
                largest_pending_data_size = nc.pending_data_size
            if nc.pending_data_size > 100:
                # Stop the first server and connect to another one asap.
                if not done_once:
                    await nc.flush(2)
                    post_flush_pending_data = nc.pending_data_size
                    await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
                    done_once = True

        self.assertTrue(largest_pending_data_size > 0)
        self.assertTrue(post_flush_pending_data == 0)

        # Confirm we have reconnected eventually
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.2)
            await asyncio.sleep(0)
        self.assertEqual(1, nc.stats["reconnects"])
        try:
            await nc.flush(2)
        except nats.errors.TimeoutError:
            # If disconnect occurs during this flush, then we will have a timeout here
            pass
        finally:
            await nc.close()

        self.assertTrue(disconnected_count >= 1)
        self.assertTrue(closed_count >= 1)

    @async_test
    async def test_custom_flush_queue_reconnect(self):
        nc = NATS()

        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "flusher_queue_size": 100,
            "reconnect_time_wait": 0.01,
        }
        await nc.connect(**options)
        largest_pending_data_size = 0
        post_flush_pending_data = None
        done_once = False

        async def cb(msg):
            pass

        await nc.subscribe("example.*", cb=cb)

        for i in range(0, 500):
            await nc.publish(f"example.{i}", b"A" * 20)
            if nc.pending_data_size > 0:
                largest_pending_data_size = nc.pending_data_size
            if nc.pending_data_size > 100:
                # Stop the first server and connect to another one asap.
                if not done_once:
                    await nc.flush(2)
                    post_flush_pending_data = nc.pending_data_size
                    await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
                    done_once = True

        self.assertTrue(largest_pending_data_size > 0)
        self.assertTrue(post_flush_pending_data == 0)

        # Confirm we have reconnected eventually
        for i in range(0, 10):
            await asyncio.sleep(0)
            await asyncio.sleep(0.2)
            await asyncio.sleep(0)
        self.assertEqual(1, nc.stats["reconnects"])
        try:
            await nc.flush(2)
        except nats.errors.TimeoutError:
            # If disconnect occurs during this flush, then we will have a timeout here
            pass
        finally:
            await nc.close()

        self.assertTrue(disconnected_count >= 1)
        self.assertTrue(closed_count >= 1)

    @async_test
    async def test_auth_reconnect(self):
        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0
        errors = []
        counter = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "error_cb": err_cb,
            "dont_randomize": True,
        }
        nc = await nats.connect(**options)
        self.assertTrue(nc.is_connected)

        async def worker_handler(msg):
            nonlocal counter
            counter += 1
            if msg.reply != "":
                await nc.publish(msg.reply, f"Reply:{counter}".encode())

        await nc.subscribe("one", cb=worker_handler)
        await nc.subscribe("two", cb=worker_handler)
        await nc.subscribe("three", cb=worker_handler)

        response = await nc.request("one", b"Help!", timeout=1)
        self.assertEqual(b"Reply:1", response.data)

        # Stop the first server and connect to another one asap.
        asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)

        # FIXME: Find better way to wait for the server to be stopped.
        await asyncio.sleep(0.5)

        response = await nc.request("three", b"Help!", timeout=1)
        self.assertEqual(b"Reply:2", response.data)
        await asyncio.sleep(0.5)
        await nc.close()
        self.assertEqual(1, nc.stats["reconnects"])
        self.assertEqual(1, closed_count)
        self.assertEqual(2, disconnected_count)
        self.assertEqual(1, reconnected_count)
        self.assertEqual(1, len(errors))
        self.assertTrue(type(errors[0]) is nats.errors.UnexpectedEOF)


class ClientAuthTokenTest(MultiServerAuthTokenTestCase):
    @async_test
    async def test_connect_with_auth_token(self):
        nc = NATS()

        options = {
            "servers": [
                "nats://token@127.0.0.1:4223",
            ]
        }
        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_connect_with_auth_token_option(self):
        nc = NATS()

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
            ],
            "token": "token",
        }
        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_connect_with_auth_token_callback(self):
        nc = NATS()

        token_call_count = 0

        def get_token():
            nonlocal token_call_count
            token_call_count += 1
            return "token"

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
            ],
            "token": get_token,
        }
        await nc.connect(**options)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc.is_connected)
        self.assertEqual(1, token_call_count)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_connect_with_bad_auth_token(self):
        nc = NATS()

        options = {
            "servers": [
                "nats://token@127.0.0.1:4225",
            ],
            "allow_reconnect": False,
            "reconnect_time_wait": 0.1,
            "max_reconnect_attempts": 1,
        }
        # Authorization Violation
        with self.assertRaises(nats.errors.Error):
            await nc.connect(**options)

        self.assertIn("auth_required", nc._server_info)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_reconnect_with_auth_token(self):
        nc = NATS()

        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        counter = 0

        async def worker_handler(msg):
            nonlocal counter
            counter += 1
            if msg.reply != "":
                await nc.publish(msg.reply, f"Reply:{counter}".encode())

        options = {
            "servers": [
                "nats://token@127.0.0.1:4223",
                "nats://token@127.0.0.1:4224",
            ],
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "dont_randomize": True,
        }
        await nc.connect(**options)
        await nc.subscribe("test", cb=worker_handler)
        self.assertIn("auth_required", nc._server_info)
        self.assertTrue(nc.is_connected)

        # Trigger a reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.sleep(1)

        await nc.subscribe("test", cb=worker_handler)
        response = await nc.request("test", b"data", timeout=1)
        self.assertEqual(b"Reply:1", response.data)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)
        self.assertEqual(1, closed_count)
        self.assertEqual(2, disconnected_count)
        self.assertEqual(1, reconnected_count)

    @async_test
    async def test_reconnect_with_auth_token_callback(self):
        nc = NATS()

        token_call_count = 0

        def get_token():
            nonlocal token_call_count
            token_call_count += 1
            return "token"

        reconnected_count = 0

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
                "nats://127.0.0.1:4224",
            ],
            "token": get_token,
            "reconnected_cb": reconnected_cb,
            "dont_randomize": True,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)
        self.assertEqual(1, token_call_count)

        # Trigger a reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.sleep(1)

        self.assertTrue(nc.is_connected)
        self.assertEqual(1, reconnected_count)
        self.assertEqual(2, token_call_count)

        await nc.close()


class ClientTLSTest(TLSServerTestCase):
    @async_test
    async def test_connect(self):
        nc = NATS()
        await nc.connect(servers=["nats://127.0.0.1:4224"], tls=self.ssl_ctx)
        self.assertEqual(nc._server_info["max_payload"], nc.max_payload)
        self.assertTrue(nc._server_info["tls_required"])
        self.assertTrue(nc._server_info["tls_verify"])
        self.assertTrue(nc.max_payload > 0)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_default_connect_using_tls_scheme(self):
        nc = NATS()

        # Will attempt to connect using TLS with default certs.
        with self.assertRaises(ssl.SSLError):
            await nc.connect(servers=["tls://127.0.0.1:4224"], allow_reconnect=False)

    @async_test
    async def test_default_connect_using_tls_scheme_in_url(self):
        nc = NATS()

        # Will attempt to connect using TLS with default certs.
        with self.assertRaises(ssl.SSLError):
            await nc.connect("tls://127.0.0.1:4224", allow_reconnect=False)

    @async_test
    async def test_connect_tls_with_custom_hostname(self):
        nc = NATS()

        # Will attempt to connect using TLS with an invalid hostname.
        with self.assertRaises(ssl.SSLError):
            await nc.connect(
                servers=["nats://127.0.0.1:4224"],
                tls=self.ssl_ctx,
                tls_hostname="nats.example",
                allow_reconnect=False,
            )

    @async_test
    async def test_subscribe(self):
        nc = NATS()
        msgs = []

        async def subscription_handler(msg):
            msgs.append(msg)

        payload = b"hello world"
        await nc.connect(servers=["nats://127.0.0.1:4224"], tls=self.ssl_ctx)
        sub = await nc.subscribe("foo", cb=subscription_handler)
        await nc.publish("foo", payload)
        await nc.publish("bar", payload)

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.publish("", b"")

        # Wait a bit for message to be received.
        await asyncio.sleep(0.2)

        self.assertEqual(1, len(msgs))
        msg = msgs[0]
        self.assertEqual("foo", msg.subject)
        self.assertEqual("", msg.reply)
        self.assertEqual(payload, msg.data)
        self.assertEqual(1, sub._received)
        await nc.close()


class ClientTLSReconnectTest(MultiTLSServerAuthTestCase):
    @async_test
    async def test_tls_reconnect(self):
        nc = NATS()
        disconnected_count = 0
        reconnected_count = 0
        closed_count = 0
        err_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected_count
            reconnected_count += 1

        async def closed_cb():
            nonlocal closed_count
            closed_count += 1

        async def err_cb(e):
            nonlocal err_count
            err_count += 1

        counter = 0

        async def worker_handler(msg):
            nonlocal counter
            counter += 1
            if msg.reply != "":
                await nc.publish(msg.reply, f"Reply:{counter}".encode())

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "disconnected_cb": disconnected_cb,
            "closed_cb": closed_cb,
            "reconnected_cb": reconnected_cb,
            "error_cb": err_cb,
            "dont_randomize": True,
            "tls": self.ssl_ctx,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        await nc.subscribe("example", cb=worker_handler)
        response = await nc.request("example", b"Help!", timeout=1)
        self.assertEqual(b"Reply:1", response.data)

        # Trigger a reconnect and should be fine
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.sleep(1)

        await nc.subscribe("example", cb=worker_handler)
        response = await nc.request("example", b"Help!", timeout=1)
        self.assertEqual(b"Reply:2", response.data)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)
        self.assertEqual(1, nc.stats["reconnects"])
        self.assertEqual(1, closed_count)
        self.assertEqual(2, disconnected_count)
        self.assertEqual(1, reconnected_count)
        self.assertEqual(1, err_count)


class ClientTLSHandshakeFirstTest(TLSServerHandshakeFirstTestCase):
    def _check_server_version_requirement(self, version):
        server_version = os.environ.get("NATS_SERVER_VERSION")
        if server_version != "main" and (
            not server_version or not server_version.startswith("v2.") or server_version < version
        ):
            pytest.skip(f"test requires nats-server@main or {version}+")

    @async_test
    async def test_connect(self):
        self._check_server_version_requirement("v2.10.0")

        nc = await nats.connect("nats://127.0.0.1:4224", tls=self.ssl_ctx, tls_handshake_first=True)
        self.assertEqual(nc._server_info["max_payload"], nc.max_payload)
        self.assertTrue(nc._server_info["tls_required"])
        self.assertTrue(nc._server_info["tls_verify"])
        self.assertTrue(nc.max_payload > 0)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_default_connect_using_tls_scheme(self):
        self._check_server_version_requirement("v2.10.0")

        nc = NATS()

        # Will attempt to connect using TLS with default certs.
        with self.assertRaises(ssl.SSLError):
            await nc.connect(
                servers=["tls://127.0.0.1:4224"],
                allow_reconnect=False,
                tls_handshake_first=True,
            )

    @async_test
    async def test_default_connect_using_tls_scheme_in_url(self):
        self._check_server_version_requirement("v2.10.0")

        nc = NATS()

        # Will attempt to connect using TLS with default certs.
        with self.assertRaises(ssl.SSLError):
            await nc.connect("tls://127.0.0.1:4224", allow_reconnect=False, tls_handshake_first=True)

    @async_test
    async def test_connect_tls_with_custom_hostname(self):
        self._check_server_version_requirement("v2.10.0")

        nc = NATS()

        # Will attempt to connect using TLS with an invalid hostname.
        with self.assertRaises(ssl.SSLError):
            await nc.connect(
                servers=["nats://127.0.0.1:4224"],
                tls=self.ssl_ctx,
                tls_hostname="nats.example",
                tls_handshake_first=True,
                allow_reconnect=False,
            )

    @async_test
    async def test_subscribe(self):
        self._check_server_version_requirement("v2.10.0")

        nc = NATS()
        msgs = []

        async def subscription_handler(msg):
            msgs.append(msg)

        payload = b"hello world"
        await nc.connect(
            servers=["nats://127.0.0.1:4224"],
            tls=self.ssl_ctx,
            tls_handshake_first=True,
        )
        sub = await nc.subscribe("foo", cb=subscription_handler)
        await nc.publish("foo", payload)
        await nc.publish("bar", payload)

        with self.assertRaises(nats.errors.BadSubjectError):
            await nc.publish("", b"")

        # Wait a bit for message to be received.
        await asyncio.sleep(0.2)

        self.assertEqual(1, len(msgs))
        msg = msgs[0]
        self.assertEqual("foo", msg.subject)
        self.assertEqual("", msg.reply)
        self.assertEqual(payload, msg.data)
        self.assertEqual(1, sub._received)
        await nc.close()


class ClusterDiscoveryTest(ClusteringTestCase):
    @async_test
    async def test_discover_servers_on_first_connect(self):
        nc = NATS()

        # Start rest of cluster members so that we receive them
        # connect_urls on the first connect.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].start)
        await asyncio.sleep(1)
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[2].start)
        await asyncio.sleep(1)

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
            ]
        }
        discovered_server_calls = 0

        async def discovered_server_cb():
            nonlocal discovered_server_calls
            discovered_server_calls += 1

        await nc.connect(**options, discovered_server_cb=discovered_server_cb)
        self.assertTrue(nc.is_connected)
        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertEqual(len(nc.servers), 3)
        self.assertEqual(len(nc.discovered_servers), 2)
        self.assertEqual(discovered_server_calls, 0)

    @async_test
    async def test_discover_servers_after_first_connect(self):
        nc = NATS()

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
            ]
        }
        discovered_server_calls = 0

        async def discovered_server_cb():
            nonlocal discovered_server_calls
            discovered_server_calls += 1

        await nc.connect(**options, discovered_server_cb=discovered_server_cb)

        # Start rest of cluster members so that we receive them
        # connect_urls on the first connect.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[1].start)
        await asyncio.sleep(1)
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[2].start)
        await asyncio.sleep(1)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertEqual(len(nc.servers), 3)
        self.assertEqual(len(nc.discovered_servers), 2)
        self.assertEqual(discovered_server_calls, 2)


class ClusterDiscoveryReconnectTest(ClusteringDiscoveryAuthTestCase):
    @async_test
    async def test_reconnect_to_new_server_with_auth(self):
        nc = NATS()
        errors = []
        reconnected = asyncio.Future()

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        options = {
            "servers": [
                "nats://127.0.0.1:4223",
            ],
            "reconnected_cb": reconnected_cb,
            "error_cb": err_cb,
            "reconnect_time_wait": 0.1,
            "user": "foo",
            "password": "bar",
        }
        await nc.connect(**options)

        # Wait for cluster to assemble...
        await asyncio.sleep(1)

        async def handler(msg):
            await nc.publish(msg.reply, b"ok")

        await nc.subscribe("foo", cb=handler)

        # Remove first member and try to reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(reconnected, 2)

        msg = await nc.request("foo", b"hi")
        self.assertEqual(b"ok", msg.data)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertTrue(len(nc.servers) > 1)
        self.assertTrue(len(nc.discovered_servers) > 0)

    @async_test
    async def test_reconnect_buf_disabled(self):
        # TODO: Fix this test. Skip it in the meantime
        #
        # The problem is that the test needs to ensure the client is in a particular state (RECONNECTING). However
        #  this is not something we can guarantee.
        pytest.skip("flaky test")
        #
        nc = NATS()
        errors = []
        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected
            if not disconnected.done():
                disconnected.set_result(True)

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        # Client with a disabled pending buffer.
        await nc.connect(
            "nats://127.0.0.1:4223",
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            error_cb=err_cb,
            reconnect_time_wait=0.5,
            user="foo",
            password="bar",
            pending_size=-1,
        )

        # Wait for cluster to assemble...
        await asyncio.sleep(1)

        async def handler(msg):
            await nc.publish(msg.reply, b"ok")

        await nc.subscribe("foo", cb=handler)

        msg = await nc.request("foo", b"hi")
        self.assertEqual(b"ok", msg.data)

        # Remove first member and try to reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(disconnected, 2)

        # Publishing while disconnected is an error if pending size is disabled.
        with self.assertRaises(nats.errors.OutboundBufferLimitError):
            await nc.request("foo", b"hi")

        with self.assertRaises(nats.errors.OutboundBufferLimitError):
            await nc.publish("foo", b"hi")

        await asyncio.wait_for(reconnected, 2)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertTrue(len(nc.servers) > 1)
        self.assertTrue(len(nc.discovered_servers) > 0)

    @async_test
    async def test_reconnect_buf_size(self):
        # TODO: Fix this test. Skip it in the meantime
        #
        # The problem is that the test needs to ensure the client is in a particular state (RECONNECTING). However
        #  this is not something we can guarantee.
        pytest.skip("flaky test")
        #
        nc = NATS()
        errors = []
        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected
            if not disconnected.done():
                disconnected.set_result(True)

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        # Client that has a very short buffer size after which it will hit
        # an outbound buffer limit error when not connected.
        await nc.connect(
            "nats://127.0.0.1:4223",
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            error_cb=err_cb,
            reconnect_time_wait=0.5,
            user="foo",
            password="bar",
            pending_size=1024,
        )

        # Wait for cluster to assemble...
        await asyncio.sleep(1)

        async def handler(msg):
            await nc.publish(msg.reply, b"ok")

        await nc.subscribe("foo", cb=handler)

        msg = await nc.request("foo", b"hi")
        self.assertEqual(b"ok", msg.data)

        # Remove first member and try to reconnect
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(disconnected, 2)

        # While reconnecting the pending data will accumulate.
        await nc.publish("foo", b"bar")
        self.assertEqual(nc._pending_data_size, 17)

        # Publishing while disconnected is an error if it hits the pending size.
        msg = ("A" * 1025).encode()
        with self.assertRaises(nats.errors.OutboundBufferLimitError):
            await nc.request("foo", msg)

        with self.assertRaises(nats.errors.OutboundBufferLimitError):
            await nc.publish("foo", msg)

        await asyncio.wait_for(reconnected, 2)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertTrue(len(nc.servers) > 1)
        self.assertTrue(len(nc.discovered_servers) > 0)

    @async_test
    async def test_buf_size_force_flush(self):
        nc = NATS()
        errors = []
        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected
            if not disconnected.done():
                disconnected.set_result(True)

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        async def err_cb(e):
            nonlocal errors
            errors.append(e)

        # Make sure that pending buffer is enforced rather than growing infinitely.
        await nc.connect(
            "nats://127.0.0.1:4223",
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            error_cb=err_cb,
            reconnect_time_wait=0.5,
            user="foo",
            password="bar",
            pending_size=1024,
            flush_timeout=10,
        )

        # Wait for cluster to assemble...
        await asyncio.sleep(1)

        async def handler(msg):
            await nc.publish(msg.reply, b"ok")

        await nc.subscribe("foo", cb=handler)

        msg = await nc.request("foo", b"hi")
        self.assertEqual(b"ok", msg.data)

        # Publishing while connected should trigger a force flush.
        payload = ("A" * 1025).encode()
        await nc.request("foo", payload)
        await nc.publish("foo", payload)
        self.assertEqual(nc._pending_data_size, 0)
        await nc.close()

        self.assertTrue(nc.is_closed)
        self.assertTrue(len(nc.servers) > 1)
        self.assertTrue(len(nc.discovered_servers) > 0)

    @async_test
    async def test_buf_size_force_flush_timeout(self):
        nc = NATS()
        errors = []
        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected
            if not disconnected.done():
                disconnected.set_result(True)

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        async def err_cb(e):
            nonlocal errors
            # print("ERROR: ", e)
            errors.append(e)

        # Make sure that pending buffer is enforced rather than growing infinitely.
        await nc.connect(
            "nats://127.0.0.1:4223",
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            error_cb=err_cb,
            reconnect_time_wait=0.5,
            user="foo",
            password="bar",
            pending_size=1,
            flush_timeout=0.00000001,
        )

        # Wait for cluster to assemble...
        await asyncio.sleep(1)

        async def handler(msg):
            # This becomes an async error
            if msg.reply:
                await nc.publish(msg.reply, b"ok")

        await nc.subscribe("foo", cb=handler)

        msg = await nc.request("foo", b"hi")
        self.assertEqual(b"ok", msg.data)

        # Publishing while connected should trigger a force flush.
        payload = ("A" * 1025).encode()

        for i in range(0, 1000):
            await nc.request("foo", payload)
            await nc.publish("foo", payload)
            self.assertEqual(nc._pending_data_size, 0)

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertTrue(len(nc.servers) > 1)
        self.assertTrue(len(nc.discovered_servers) > 0)

        for e in errors:
            self.assertTrue(type(e) is nats.errors.FlushTimeoutError)
            break


class ConnectFailuresTest(SingleServerTestCase):
    @async_test
    async def test_empty_info_op_uses_defaults(self):
        async def bad_server(reader, writer):
            writer.write(b"INFO {}\r\n")
            await writer.drain()

            data = await reader.readline()
            await asyncio.sleep(0.2)
            writer.close()

        await asyncio.start_server(bad_server, "127.0.0.1", 4555)

        disconnected_count = 0

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
            ],
            "disconnected_cb": disconnected_cb,
        }
        await nc.connect(**options)
        self.assertEqual(nc.max_payload, 1048576)

        await nc.close()
        self.assertEqual(1, disconnected_count)

    @async_test
    async def test_empty_response_from_server(self):
        async def bad_server(reader, writer):
            writer.write(b"")
            await asyncio.sleep(0.2)
            writer.close()

        await asyncio.start_server(bad_server, "127.0.0.1", 4555)

        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
            ],
            "error_cb": error_cb,
            "allow_reconnect": False,
        }

        with self.assertRaises(nats.errors.Error):
            await nc.connect(**options)
        self.assertEqual(1, len(errors))
        self.assertEqual(errors[0], nc.last_error)

    @async_test
    async def test_malformed_info_response_from_server(self):
        async def bad_server(reader, writer):
            writer.write(b"INF")
            await asyncio.sleep(0.2)
            writer.close()

        await asyncio.start_server(bad_server, "127.0.0.1", 4555)

        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
            ],
            "error_cb": error_cb,
            "allow_reconnect": False,
        }

        with self.assertRaises(nats.errors.Error):
            await nc.connect(**options)
        self.assertEqual(1, len(errors))
        self.assertEqual(errors[0], nc.last_error)

    @async_test
    async def test_malformed_info_json_response_from_server(self):
        async def bad_server(reader, writer):
            writer.write(b"INFO {\r\n")
            await asyncio.sleep(0.2)
            writer.close()

        await asyncio.start_server(bad_server, "127.0.0.1", 4555)

        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
            ],
            "error_cb": error_cb,
            "allow_reconnect": False,
        }

        with self.assertRaises(nats.errors.Error):
            await nc.connect(**options)
        self.assertEqual(1, len(errors))
        self.assertEqual(errors[0], nc.last_error)
        await asyncio.sleep(0.5)

    @async_test
    async def test_connect_timeout(self):
        async def slow_server(reader, writer):
            await asyncio.sleep(1)
            writer.close()

        await asyncio.start_server(slow_server, "127.0.0.1", 4555)

        disconnected_count = 0
        reconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
            ],
            "disconnected_cb": disconnected_cb,
            "reconnected_cb": reconnected_cb,
            "connect_timeout": 0.5,
            "dont_randomize": True,
            "allow_reconnect": False,
        }

        with self.assertRaises(asyncio.TimeoutError):
            await nc.connect(**options)

        await nc.close()
        await asyncio.sleep(0.5)
        self.assertEqual(1, disconnected_count)

    @async_test
    async def test_connect_timeout_then_connect_to_healthy_server(self):
        async def slow_server(reader, writer):
            await asyncio.sleep(1)
            writer.close()

        await asyncio.start_server(slow_server, "127.0.0.1", 4555)

        disconnected_count = 0
        reconnected = asyncio.Future()

        async def disconnected_cb():
            nonlocal disconnected_count
            disconnected_count += 1

        async def reconnected_cb():
            nonlocal reconnected
            reconnected.set_result(True)

        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        nc = NATS()
        options = {
            "servers": [
                "nats://127.0.0.1:4555",
                "nats://127.0.0.1:4222",
            ],
            "disconnected_cb": disconnected_cb,
            "reconnected_cb": reconnected_cb,
            "error_cb": error_cb,
            "connect_timeout": 0.5,
            "dont_randomize": True,
        }

        await nc.connect(**options)

        # Should have reconnected to healthy server.
        self.assertTrue(nc.is_connected)

        for i in range(0, 10):
            await nc.publish("foo", b"ok ok")
        await nc.flush()
        await nc.close()

        self.assertEqual(1, len(errors))
        self.assertTrue(type(errors[0]) is asyncio.TimeoutError)
        await asyncio.sleep(0.5)
        self.assertEqual(1, disconnected_count)

    @async_test
    async def test_transport_close_with_none_writer_no_error(self):
        """Test that transport.close() doesn't raise AttributeError when _io_writer is None.

        Direct unit test for issue #785 fix.
        """
        from nats.aio.transport import TcpTransport

        transport = TcpTransport()
        self.assertIsNone(transport._io_writer)

        transport.close()
        await transport.wait_closed()


class ClientDrainTest(SingleServerTestCase):
    @async_test
    async def test_drain_subscription(self):
        nc = NATS()

        future = asyncio.Future()

        async def closed_cb():
            nonlocal future
            future.set_result(True)

        await nc.connect(closed_cb=closed_cb)

        await nc.drain()

        # Should be closed after draining
        await asyncio.wait_for(future, 1)

        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_drain_single_subscription(self):
        nc = NATS()
        await nc.connect()

        msgs = []

        # Should be replying the request response...
        async def handler(msg):
            nonlocal msgs
            msgs.append(msg)
            if len(msgs) == 10:
                await asyncio.sleep(0.5)

        sub = await nc.subscribe("foo", cb=handler)

        for i in range(0, 200):
            await nc.publish("foo", b"hi")

            # Relinquish control so that messages are processed.
            await asyncio.sleep(0)
        await nc.flush()

        before_drain = sub._pending_queue.qsize()
        self.assertTrue(before_drain > 0)

        # TODO: Calling double drain on the same sub should be prevented?
        drain_task = sub.drain()
        await asyncio.wait_for(drain_task, 1)

        for i in range(0, 200):
            await nc.publish("foo", b"hi")

            # Relinquish control so that messages are processed.
            await asyncio.sleep(0)

        # No more messages should have been processed.
        after_drain = sub._pending_queue.qsize()
        self.assertEqual(0, after_drain)
        self.assertEqual(200, len(msgs))

        await nc.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)

    @async_test
    async def test_drain_subscription_with_future(self):
        nc = NATS()
        await nc.connect()

        fut = asyncio.Future()
        sub = await nc.subscribe("foo", future=fut)

        await nc.publish("foo", b"hi")
        await nc.flush()

        drain_task = sub.drain()
        await asyncio.wait_for(drain_task, 1)
        await asyncio.wait_for(fut, 1)
        msg = fut.result()
        self.assertEqual(msg.subject, "foo")
        await nc.close()

    @async_test
    async def test_cancelled_drain_stops_subscription(self):
        nc = NATS()
        await nc.connect()

        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(msg):
            started.set()
            await release.wait()

        sub = await nc.subscribe("foo", cb=handler)
        await nc.publish("foo", b"hi")
        await nc.flush()
        await asyncio.wait_for(started.wait(), 1)

        # The handler is blocked, so drain waits for it until it is cancelled.
        drain_task = asyncio.create_task(sub.drain())
        await asyncio.sleep(0.1)
        self.assertFalse(drain_task.done())
        drain_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await drain_task

        # The subscription must not keep processing messages after a
        # cancelled drain, since it can no longer be unsubscribed.
        await asyncio.wait([sub._wait_for_msgs_task], timeout=1)
        self.assertTrue(sub._wait_for_msgs_task.done())
        self.assertNotIn(sub._id, nc._subs)

        await nc.close()

    @async_test
    async def test_drain_connection(self):
        drain_done = asyncio.Future()

        nc = NATS()
        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        async def closed_cb():
            nonlocal drain_done
            drain_done.set_result(True)

        await nc.connect(closed_cb=closed_cb, error_cb=error_cb)

        nc2 = NATS()
        await nc2.connect(drain_timeout=5)

        msgs = []

        async def handler(msg):
            if len(msgs) % 20 == 1:
                await asyncio.sleep(0.2)
            await nc.publish(msg.reply, b"OK!", reply=msg.subject)
            await nc2.flush()

        sub_foo = await nc.subscribe("foo", cb=handler)
        sub_bar = await nc.subscribe("bar", cb=handler)
        sub_quux = await nc.subscribe("quux", cb=handler)

        async def replies(msg):
            nonlocal msgs
            msgs.append(msg)

        await nc2.subscribe("my-replies.*", cb=replies)
        for i in range(0, 201):
            await nc2.publish("foo", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")
            await nc2.publish("bar", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")
            await nc2.publish("quux", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")

            # Relinquish control so that messages are processed.
            await asyncio.sleep(0)
        await nc2.flush()

        self.assertTrue(sub_foo._pending_queue.qsize() > 0)
        self.assertTrue(sub_bar._pending_queue.qsize() > 0)
        self.assertTrue(sub_quux._pending_queue.qsize() > 0)

        # Drain and close the connection. In case of timeout then
        # an async error will be emitted via the error callback.
        task = asyncio.create_task(nc.drain())

        # Let the draining task a bit of time to run...
        await asyncio.sleep(0.1)

        with self.assertRaises(nats.errors.ConnectionDrainingError):
            await nc.subscribe("hello", cb=handler)

        with self.assertRaises(nats.errors.ConnectionDrainingError):
            await nc.subscribe("hello", cb=handler)

        # State should be closed here already,
        await asyncio.wait_for(task, 5)
        await asyncio.wait_for(drain_done, 5)

        self.assertEqual(sub_foo._pending_queue.qsize(), 0)
        self.assertEqual(sub_bar._pending_queue.qsize(), 0)
        self.assertEqual(sub_quux._pending_queue.qsize(), 0)
        self.assertEqual(0, len(nc._subs.items()))
        self.assertEqual(1, len(nc2._subs.items()))
        self.assertTrue(len(msgs) > 599)

        # No need to close since drain reaches the closed state.
        with self.assertRaises(nats.errors.ConnectionClosedError):
            await nc.drain()

        await nc2.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)
        self.assertTrue(nc2.is_closed)
        self.assertFalse(nc2.is_connected)

    @async_test
    async def test_drain_connection_timeout(self):
        drain_done = asyncio.Future()

        nc = NATS()
        errors = []

        async def error_cb(e):
            nonlocal errors
            errors.append(e)

        async def closed_cb():
            nonlocal drain_done
            drain_done.set_result(True)

        await nc.connect(closed_cb=closed_cb, error_cb=error_cb, drain_timeout=0.1)

        nc2 = NATS()
        await nc2.connect()

        msgs = []

        async def handler(msg):
            if len(msgs) % 20 == 1:
                await asyncio.sleep(0.2)
            if len(msgs) % 50 == 1:
                await asyncio.sleep(0.5)
            await nc.publish(msg.reply, b"OK!", reply=msg.subject)
            await nc2.flush()

        await nc.subscribe("foo", cb=handler)
        await nc.subscribe("bar", cb=handler)
        await nc.subscribe("quux", cb=handler)

        async def replies(msg):
            nonlocal msgs
            msgs.append(msg)

        await nc2.subscribe("my-replies.*", cb=replies)
        for i in range(0, 201):
            await nc2.publish("foo", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")
            await nc2.publish("bar", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")
            await nc2.publish("quux", b"help", reply=f"my-replies.{nc._nuid.next().decode()}")

            # Relinquish control so that messages are processed.
            await asyncio.sleep(0)
        await nc2.flush()

        # Drain and close the connection. In case of timeout then
        # an async error will be emitted via the error callback.
        await nc.drain()
        self.assertTrue(isinstance(errors[0], nats.errors.DrainTimeoutError))

        # No need to close since drain reaches the closed state.
        # await nc.close()
        await nc2.close()
        self.assertTrue(nc.is_closed)
        self.assertFalse(nc.is_connected)
        self.assertTrue(nc2.is_closed)
        self.assertFalse(nc2.is_connected)

    @async_test
    async def test_non_async_callbacks_raise_error(self):
        nc = NATS()

        def f():
            pass

        for cb in [
            "error_cb",
            "disconnected_cb",
            "discovered_server_cb",
            "closed_cb",
            "reconnected_cb",
        ]:
            with self.assertRaises(nats.errors.InvalidCallbackTypeError):
                await nc.connect(
                    servers=["nats://127.0.0.1:4222"],
                    max_reconnect_attempts=2,
                    reconnect_time_wait=0.2,
                    **{cb: f},
                )

    @async_test
    async def test_protocol_mixing(self):
        nc = NATS()
        with self.assertRaises(nats.errors.Error):
            await nc.connect(servers=["nats://127.0.0.1:4222", "ws://127.0.0.1:8080"])
        with self.assertRaises(nats.errors.Error):
            await nc.connect(servers=["nats://127.0.0.1:4222", "wss://127.0.0.1:8080"])
        with self.assertRaises(nats.errors.Error):
            await nc.connect(servers=["tls://127.0.0.1:4222", "wss://127.0.0.1:8080"])

    @async_test
    async def test_drain_cancelled_errors_raised(self):
        nc = NATS()
        await nc.connect()

        async def cb(msg):
            await asyncio.sleep(20)

        sub = await nc.subscribe("test.sub", cb=cb)
        await nc.publish("test.sub")
        await nc.publish("test.sub")
        await asyncio.sleep(0.1)
        with self.assertRaises(asyncio.CancelledError):
            with mock.patch(
                "asyncio.wait_for",
                mock.AsyncMock(side_effect=asyncio.CancelledError),
            ):
                await sub.drain()
        await nc.close()


class NoAuthUserClientTest(NoAuthUserServerTestCase):
    @async_test
    async def test_connect_user(self):
        fut = asyncio.Future()

        async def err_cb(e):
            if not fut.done():
                fut.set_result(e)

        nc = await nats.connect(
            "nats://127.0.0.1:4555",
            user="bar",
            password="bar",
            error_cb=err_cb,
        )
        sub = await nc.subscribe("foo")
        await nc.flush()
        await asyncio.sleep(0)
        await nc.publish("foo", b"hello")
        await asyncio.wait_for(fut, 2)
        err = fut.result()
        assert str(err) == 'nats: permissions violation for subscription to "foo"'

        nc2 = await nats.connect(
            "nats://127.0.0.1:4555",
        )

        async def cb(msg):
            await msg.respond(b"pong")

        sub2 = await nc2.subscribe("foo", cb=cb)
        await nc2.flush()
        resp = await nc2.request("foo", b"ping")
        assert resp.data == b"pong"

        await nc2.close()
        await nc.close()

    @async_test
    async def test_connect_user_from_server(self):
        fut = asyncio.Future()

        async def err_cb(e):
            if not fut.done():
                fut.set_result(e)

        nc = await nats.connect(
            "nats://bar:bar@127.0.0.1:4555",
            error_cb=err_cb,
        )
        sub = await nc.subscribe("foo")
        await nc.flush()
        await asyncio.sleep(0)
        await nc.publish("foo", b"hello")
        await asyncio.wait_for(fut, 2)
        err = fut.result()
        assert str(err) == 'nats: permissions violation for subscription to "foo"'

        nc2 = await nats.connect(
            "nats://127.0.0.1:4555",
        )

        async def cb(msg):
            await msg.respond(b"pong")

        sub2 = await nc2.subscribe("foo", cb=cb)
        await nc2.flush()
        resp = await nc2.request("foo", b"ping")
        assert resp.data == b"pong"

        await nc2.close()
        await nc.close()


class ClientDisconnectTest(SingleServerTestCase):
    @async_test
    async def test_reconnect_on_unexpected_read_loop_error(self):
        reconnected = asyncio.Future()

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        nc = await nats.connect(reconnected_cb=reconnected_cb, reconnect_time_wait=0.1)
        await nc.subscribe("foo")
        await nc.flush()

        parse = nc._ps.parse

        async def failing_parse(data=b""):
            nc._ps.parse = parse
            raise TypeError("unexpected")

        nc._ps.parse = failing_parse
        with self.assertLogs("nats.aio.client", level="ERROR"):
            await nc.publish("foo", b"bar")
            await asyncio.wait_for(reconnected, 5)

        self.assertTrue(nc.is_connected)
        await nc.flush()
        await nc.close()

    @async_test
    async def test_close_while_disconnected(self):
        reconnected = asyncio.Future()
        disconnected = asyncio.Future()
        errors = []
        disconnected_states = []

        async def error_cb(err):
            errors.append(err)

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        async def disconnected_cb():
            disconnected_states.append(nc._status)
            if not disconnected.done():
                disconnected.set_result(True)

        nc = await nats.connect(
            "localhost:4222",
            reconnected_cb=reconnected_cb,
            disconnected_cb=disconnected_cb,
            error_cb=error_cb,
        )
        sub = await nc.subscribe("foo")
        await nc.publish("foo", b"First")
        await nc.flush()
        msg = await sub.next_msg()
        self.assertEqual(msg.data, b"First")

        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(disconnected, 2)
        await nc.close()

        disconnected_states[0] == NATS.RECONNECTING
        disconnected_states[1] == NATS.CLOSED

    @async_test
    async def test_disconnected_cb_called_when_allow_reconnect_false(self):
        disconnected = asyncio.Future()
        closed = asyncio.Future()

        async def disconnected_cb():
            if not disconnected.done():
                disconnected.set_result(True)

        async def closed_cb():
            if not closed.done():
                closed.set_result(True)

        nc = await nats.connect(
            "localhost:4222",
            allow_reconnect=False,
            disconnected_cb=disconnected_cb,
            closed_cb=closed_cb,
        )
        self.assertTrue(nc.is_connected)

        # Kill the server to trigger a connection loss.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)

        # Both callbacks should fire even with allow_reconnect=False.
        await asyncio.wait_for(disconnected, 5)
        await asyncio.wait_for(closed, 5)
        self.assertTrue(nc.is_closed)


class ClientServerPoolTest(MultiServerAuthTestCase):
    @async_test
    async def test_server_pool_property(self):
        nc = NATS()
        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        pool = nc.server_pool
        self.assertEqual(2, len(pool))
        self.assertEqual("127.0.0.1", pool[0].uri.hostname)
        self.assertIn(pool[0].uri.port, (4223, 4224))
        # Verify it's a copy (modifying it doesn't affect internal state).
        pool.pop()
        self.assertEqual(2, len(nc.server_pool))

        await nc.close()

    @async_test
    async def test_set_server_pool(self):
        nc = NATS()
        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        # Replace pool with only one server.
        nc.set_server_pool(["nats://hoge:fuga@127.0.0.1:4224"])
        pool = nc.server_pool
        self.assertEqual(1, len(pool))
        self.assertEqual(4224, pool[0].uri.port)

        await nc.close()

    @async_test
    async def test_set_server_pool_preserves_reconnect_count(self):
        nc = NATS()
        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        # Find and bump reconnects on 4224 to verify preservation.
        for s in nc._server_pool:
            if s.uri.port == 4224:
                s.reconnects = 5

        nc.set_server_pool(
            [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ]
        )

        for s in nc._server_pool:
            if s.uri.port == 4223:
                self.assertEqual(0, s.reconnects)
            elif s.uri.port == 4224:
                self.assertEqual(5, s.reconnects)

        await nc.close()

    @async_test
    async def test_set_server_pool_when_closed(self):
        nc = NATS()
        options = {
            "servers": ["nats://foo:bar@127.0.0.1:4223"],
        }
        await nc.connect(**options)
        await nc.close()
        with self.assertRaises(nats.errors.ConnectionClosedError):
            nc.set_server_pool(["nats://foo:bar@127.0.0.1:4223"])

    @async_test
    async def test_set_server_pool_reconnects_to_new_pool(self):
        nc = NATS()

        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        async def disconnected_cb():
            if not disconnected.done():
                disconnected.set_result(True)

        options = {
            "servers": ["nats://foo:bar@127.0.0.1:4223"],
            "dont_randomize": True,
            "reconnect_time_wait": 0.2,
            "max_reconnect_attempts": 10,
            "reconnected_cb": reconnected_cb,
            "disconnected_cb": disconnected_cb,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        # Set pool to second server before stopping first.
        nc.set_server_pool(
            [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ]
        )

        # Stop the first server to trigger reconnect.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(reconnected, 5)

        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4224)

        await nc.close()


class ClientReconnectToServerHandlerTest(MultiServerAuthTestCase):
    @async_test
    async def test_reconnect_to_server_handler(self):
        nc = NATS()

        reconnected = asyncio.Future()
        handler_calls = []

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        def handler(servers, server_info):
            handler_calls.append(servers)
            # Always pick the second server.
            for s in servers:
                if s.uri.port == 4224:
                    return s, 0
            return None, 0

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnect_time_wait": 0.2,
            "max_reconnect_attempts": 10,
            "reconnected_cb": reconnected_cb,
            "reconnect_to_server_handler": handler,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        # Stop first server to trigger reconnect.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(reconnected, 5)

        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4224)
        self.assertTrue(len(handler_calls) >= 1)
        # Handler should have received server snapshots.
        self.assertEqual(2, len(handler_calls[0]))

        await nc.close()

    @async_test
    async def test_reconnect_to_server_handler_with_delay(self):
        nc = NATS()

        reconnected = asyncio.Future()
        disconnected = asyncio.Future()

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        async def disconnected_cb():
            if not disconnected.done():
                disconnected.set_result(True)

        def handler(servers, server_info):
            for s in servers:
                if s.uri.port == 4224:
                    return s, 0.5
            return None, 0

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnect_time_wait": 0.2,
            "max_reconnect_attempts": 10,
            "reconnected_cb": reconnected_cb,
            "disconnected_cb": disconnected_cb,
            "reconnect_to_server_handler": handler,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(disconnected, 5)
        disconnect_time = time.monotonic()
        await asyncio.wait_for(reconnected, 5)
        reconnect_time = time.monotonic()

        self.assertTrue(nc.is_connected)
        # Verify the delay was respected (at least 0.4s to account for timing).
        self.assertGreaterEqual(reconnect_time - disconnect_time, 0.4)

        await nc.close()

    @async_test
    async def test_reconnect_to_server_handler_invalid_server(self):
        nc = NATS()

        reconnected = asyncio.Future()
        handler_errors = []

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        async def err_cb(e):
            handler_errors.append(e)

        call_count = 0

        def handler(servers, server_info):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                # Return a server not in the pool.
                from nats.aio.client import Server

                return Server(uri=nats.aio.client.Client._parse_server_uri("nats://127.0.0.1:9999")), 0
            # On subsequent calls, return None to fall back to default.
            return None, 0

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnect_time_wait": 0.2,
            "max_reconnect_attempts": 10,
            "reconnected_cb": reconnected_cb,
            "error_cb": err_cb,
            "reconnect_to_server_handler": handler,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(reconnected, 5)

        self.assertTrue(nc.is_connected)
        # Should have received a ServerNotInPoolError on first attempt.
        server_not_in_pool_errors = [e for e in handler_errors if isinstance(e, nats.errors.ServerNotInPoolError)]
        self.assertTrue(len(server_not_in_pool_errors) >= 1)

        await nc.close()

    @async_test
    async def test_reconnect_to_server_handler_receives_server_info(self):
        nc = NATS()

        reconnected = asyncio.Future()
        received_info = None

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        def handler(servers, server_info):
            nonlocal received_info
            received_info = server_info
            for s in servers:
                if s.uri.port == 4224:
                    return s, 0
            return None, 0

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnect_time_wait": 0.2,
            "max_reconnect_attempts": 10,
            "reconnected_cb": reconnected_cb,
            "reconnect_to_server_handler": handler,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].stop)
        await asyncio.wait_for(reconnected, 5)

        # Handler should have received the server info dict.
        self.assertIsNotNone(received_info)
        self.assertIn("server_id", received_info)
        self.assertIn("max_payload", received_info)

        await nc.close()


class ClientLameDuckModeTest(MultiServerAuthTestCase):
    @async_test
    async def test_lame_duck_callback(self):
        nc = NATS()
        lame_duck_fired = asyncio.Future()

        async def lame_duck_mode_cb():
            if not lame_duck_fired.done():
                lame_duck_fired.set_result(True)

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "lame_duck_mode_cb": lame_duck_mode_cb,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4223)

        # Signal the server to enter lame duck mode.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].send_signal, signal.SIGUSR2)

        # Callback should fire.
        await asyncio.wait_for(lame_duck_fired, 5)

        # No auto-reconnect -- user decides what to do in the callback.
        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4223)

        await nc.close()

    @async_test
    async def test_lame_duck_callback_with_force_reconnect(self):
        nc = NATS()
        reconnected = asyncio.Future()

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        async def lame_duck_mode_cb():
            await nc.force_reconnect()

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnected_cb": reconnected_cb,
            "lame_duck_mode_cb": lame_duck_mode_cb,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4223)

        # Signal the server to enter lame duck mode.
        await asyncio.get_running_loop().run_in_executor(None, self.server_pool[0].send_signal, signal.SIGUSR2)

        # Callback calls force_reconnect, so client should move to the other server.
        await asyncio.wait_for(reconnected, 5)
        self.assertTrue(nc.is_connected)
        self.assertEqual(nc.connected_url.port, 4224)

        await nc.close()

    @async_test
    async def test_force_reconnect(self):
        nc = NATS()
        reconnected = asyncio.Future()

        async def reconnected_cb():
            if not reconnected.done():
                reconnected.set_result(True)

        options = {
            "servers": [
                "nats://foo:bar@127.0.0.1:4223",
                "nats://hoge:fuga@127.0.0.1:4224",
            ],
            "dont_randomize": True,
            "reconnected_cb": reconnected_cb,
        }
        await nc.connect(**options)
        self.assertTrue(nc.is_connected)

        await nc.force_reconnect()
        await asyncio.wait_for(reconnected, 5)
        self.assertTrue(nc.is_connected)

        await nc.close()


if __name__ == "__main__":
    import sys

    runner = unittest.TextTestRunner(stream=sys.stdout)
    unittest.main(verbosity=2, exit=False, testRunner=runner)
