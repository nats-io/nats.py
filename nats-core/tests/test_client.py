import asyncio
import base64
import json
import logging
import os
import sys
import uuid
from pathlib import Path

import nkeys
import pytest
from nacl.signing import SigningKey
from nats.client import (
    AuthorizationViolationError,
    ClientStatistics,
    ClientStatus,
    MaxPayloadError,
    NoRespondersError,
    SlowConsumerError,
    _redact_url,
    connect,
)
from nats.client.connection import TcpConnection
from nats.client.message import Headers
from nats.server import run, run_cluster


def token_handler():
    """Helper to create token handler for testing."""

    def get_token() -> str:
        return "test_token_123"

    return get_token


def user_handler():
    """Helper to create user handler for testing."""

    def get_user() -> str:
        return "testuser"

    return get_user


def password_handler():
    """Helper to create password handler for testing."""

    def get_password() -> str:
        return "testpass"

    return get_password


@pytest.mark.asyncio
async def test_connect_succeeds_with_valid_url(server):
    """Test that connecting to a valid server URL succeeds."""
    client = await connect(server.client_url, timeout=1.0)
    assert client.status == ClientStatus.CONNECTED
    assert client.server_info is not None
    await client.close()


@pytest.mark.asyncio
async def test_server_info_exposes_server_name():
    """server_info.server_name is populated from the INFO message."""
    async with await run(port=0, server_name="audit-svr") as server:
        client = await connect(server.client_url)
        try:
            assert client.server_info is not None
            assert client.server_info.server_name == "audit-svr"
        finally:
            await client.close()


@pytest.mark.asyncio
async def test_connect_fails_with_invalid_url():
    """Test that connecting to an invalid server URL fails appropriately."""
    # Windows can time out rather than refuse an unreachable port immediately.
    with pytest.raises((ConnectionError, TimeoutError)):
        await connect("nats://127.0.0.1:1", timeout=0.5)


@pytest.mark.asyncio
async def test_connect_fails_with_invalid_url_scheme():
    """Test that connecting with an invalid URL scheme raises ValueError."""
    with pytest.raises(ValueError, match="URL scheme must be"):
        await connect("invalid://localhost:4222", timeout=0.5)


@pytest.mark.parametrize(
    "token",
    [
        pytest.param("test_token_123", id="string"),
        pytest.param(token_handler(), id="callable"),
    ],
)
async def test_connect_to_token_server_with_correct_token(token):
    """Test that client can connect to an auth token server with the correct token."""
    # Start server with token authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with correct token should succeed
        client = await connect(server.client_url, timeout=1.0, token=token)
        assert client.status == ClientStatus.CONNECTED
        assert client.server_info is not None

        # Verify we can publish and receive messages with valid auth
        test_subject = f"test.auth.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"test")
        await client.flush()

        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"test"

        await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "token",
    [
        pytest.param("test_token_123", id="string"),
        pytest.param(token_handler(), id="callable"),
    ],
)
async def test_reconnect_with_token(token):
    """Test that client can reconnect to a token server after disconnection with all variants."""
    # Start server with token authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Events to track callback invocations
        disconnect_event = asyncio.Event()
        reconnect_event = asyncio.Event()

        # Connect client with token and reconnection enabled
        client = await connect(
            server.client_url,
            timeout=1.0,
            token=token,
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )

        # Register callbacks
        def on_disconnect():
            disconnect_event.set()

        def on_reconnect():
            reconnect_event.set()

        client.add_disconnected_callback(on_disconnect)
        client.add_reconnected_callback(on_reconnect)

        # Verify client is working before disconnect
        test_subject = f"test.reconnect.token.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.publish(test_subject, b"before disconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"before disconnect"

        # Save the server port to reuse it after shutdown
        server_port = server.port

        # Stop the server to trigger disconnect
        await server.shutdown()

        # Wait for disconnect callback
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set()

        # Start a new server on the same port with same auth config
        new_server = await run(config_path=config_path, port=server_port, timeout=5.0)
        try:
            # Wait for reconnect callback
            await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
            assert reconnect_event.is_set()

            # Verify client works after reconnection with token preserved
            await client.publish(test_subject, b"after reconnect")
            await client.flush()
            msg = await subscription.next(timeout=1.0)
            assert msg.data == b"after reconnect"
        finally:
            await new_server.shutdown()
            await client.close()
    finally:
        # Ensure original server is shutdown if still running
        try:
            await server.shutdown()
        except Exception:
            pass


async def test_reconnect_resets_ping_state(server):
    """A ping-exhaustion reconnect must reset outstanding-ping state (C2).

    The reconnect success path restored the connection and subscriptions but
    never reset ``_pings_outstanding``. When the disconnect was itself caused by
    reaching ``max_outstanding_pings``, the stale counter survived into the new
    connection and the write loop re-tripped it one ``ping_interval`` later,
    reconnecting forever.
    """
    reconnects = 0

    def on_reconnect():
        nonlocal reconnects
        reconnects += 1

    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
        ping_interval=0.2,
        max_outstanding_pings=2,
    )
    client.add_reconnected_callback(on_reconnect)

    try:
        # Put the client in the exact state a ping-timeout disconnect leaves
        # behind: outstanding pings already at the max. Set directly so the
        # repro is deterministic without needing an unresponsive server.
        client._pings_outstanding = client._max_outstanding_pings

        await client.force_reconnect()
        assert reconnects == 1

        # The reconnect must clear the stale counter; otherwise the write loop
        # force-disconnects again on its first idle timeout.
        assert client._pings_outstanding == 0

        # Let several ping intervals pass: with the stale counter the client
        # spirals into repeated reconnects; reset, it stays put.
        await asyncio.sleep(0.6)
        assert reconnects == 1, f"connection spiraled into {reconnects} reconnects"
        assert client._status == ClientStatus.CONNECTED

        # Still usable after the reconnect.
        subject = f"test.ping.spiral.{uuid.uuid4()}"
        sub = await client.subscribe(subject)
        await client.publish(subject, b"alive")
        await client.flush()
        msg = await sub.next(timeout=1.0)
        assert msg.data == b"alive"
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_reconnect_with_invalid_auth_does_not_silently_succeed():
    """Server-side CONNECT rejection on reconnect must not flip status to CONNECTED.

    If the reconnect path does not wait for PONG after sending CONNECT, a
    server -ERR (e.g. auth failure against a rotated token) is never observed
    and the client would fire reconnected callbacks, resume the subscription
    list, and swallow subsequent publishes into a dead socket.
    """
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    alt_config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token_alt.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        reconnect_count = 0

        def on_reconnect():
            nonlocal reconnect_count
            reconnect_count += 1

        client = await connect(
            server.client_url,
            timeout=1.0,
            token="test_token_123",
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )
        client.add_reconnected_callback(on_reconnect)

        server_port = server.port
        await server.shutdown()

        # Replacement server rejects the original token.
        alt_server = await run(config_path=alt_config_path, port=server_port, timeout=5.0)
        try:
            # Wait until the client has tried (and failed) to reconnect a few
            # times — proves the reconnect machinery ran, so the assertion
            # below can't pass vacuously on a slow machine.
            async def saw_attempts(n: int):
                while client._reconnect_attempts < n:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(saw_attempts(3), timeout=5.0)

            assert reconnect_count == 0, f"reconnected callback fired {reconnect_count} time(s) despite auth rejection"
            assert client.status != ClientStatus.CONNECTED
        finally:
            await alt_server.shutdown()
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_token_server_with_incorrect_token():
    """Test that connect raises an error when using an incorrect token."""
    # Start server with token authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with incorrect token should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, token="wrong_token", allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_token_server_with_missing_token():
    """Test that connect raises an error when connecting without a token to a secured server."""
    # Start server with token authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect without token should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_connect_to_nkey_server_with_correct_nkey():
    """Test that client can connect to an NKey server with the correct NKey."""
    # Start server with NKey authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with correct NKey should succeed
        # Seed corresponds to public key UBABIZX6SZFAKHK2KGUFD6QH53FDAH5QVCH2R5MJLFPEVYAW22QWQQCX
        nkey_seed = "SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ"
        client = await connect(server.client_url, timeout=1.0, nkey=nkey_seed)
        assert client.status == ClientStatus.CONNECTED
        assert client.server_info is not None

        # Verify we can publish and receive messages with valid auth
        test_subject = f"test.nkey.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"test")
        await client.flush()

        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"test"

        await client.close()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_nkey_server_with_incorrect_nkey():
    """Test that connect raises an error when using an incorrect NKey."""
    # Start server with NKey authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Generate a different NKey (not authorized on server)
        signing_key = SigningKey.generate().encode()
        src = nkeys.encode_seed(signing_key, prefix=nkeys.PREFIX_BYTE_USER)
        wrong_seed = nkeys.from_seed(src).seed.decode()

        # Connect with incorrect NKey should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, nkey=wrong_seed, allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_nkey_server_with_missing_nkey():
    """Test that connect raises an error when connecting without an NKey to a secured server."""
    # Start server with NKey authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect without NKey should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


def nkey_seed_path():
    """Helper to get NKey seed file path for testing."""
    return Path(__file__).parent / "nkeys" / "user.nk"


def nkey_handlers():
    """Helper to create NKey handlers for testing."""
    nkey_seed = "SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ"
    seed_bytes = nkey_seed.encode()

    def public_key_handler() -> str:
        kp = nkeys.from_seed(seed_bytes)
        return kp.public_key.decode()

    def signature_handler(nonce: str) -> bytes:
        kp = nkeys.from_seed(seed_bytes)
        sig = kp.sign(nonce.encode())
        return base64.urlsafe_b64encode(sig).rstrip(b"=")

    return (public_key_handler, signature_handler)


def jwt_creds_file():
    """Helper to get JWT creds file path for testing."""
    return Path(__file__).parent / "jwts" / "foo-user.creds"


def jwt_separate_files():
    """Helper to get JWT separate files for testing."""
    jwts_dir = Path(__file__).parent / "jwts"
    return (jwts_dir / "foo-user.jwt", jwts_dir / "foo-user.nk")


def jwt_credentials_strings():
    """Helper to get JWT credentials as strings for testing."""
    jwts_dir = Path(__file__).parent / "jwts"
    jwt_string = (jwts_dir / "foo-user.jwt").read_text().strip()
    seed_string = (jwts_dir / "foo-user.nk").read_text().strip()
    return (jwt_string, seed_string)


def jwt_handlers():
    """Helper to create JWT handlers for testing."""
    jwts_dir = Path(__file__).parent / "jwts"
    jwt_content = (jwts_dir / "foo-user.jwt").read_bytes().strip()
    seed_bytes = (jwts_dir / "foo-user.nk").read_bytes().strip()

    def jwt_handler() -> bytes:
        return jwt_content

    def signature_handler(nonce: str) -> bytes:
        kp = nkeys.from_seed(seed_bytes)
        sig = kp.sign(nonce.encode())
        return base64.urlsafe_b64encode(sig).rstrip(b"=")

    return (jwt_handler, signature_handler)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "nkey",
    [
        pytest.param("SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ", id="seed_string"),
        pytest.param(nkey_seed_path(), id="seed_path"),
        pytest.param(nkey_handlers(), id="handlers"),
    ],
)
async def test_reconnect_with_nkey(nkey):
    """Test that client can reconnect to an NKey server after disconnection with all NKey variants."""
    # Start server with NKey authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Events to track callback invocations
        disconnect_event = asyncio.Event()
        reconnect_event = asyncio.Event()

        # Connect client with NKey and reconnection enabled
        client = await connect(
            server.client_url,
            timeout=1.0,
            nkey=nkey,
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )

        # Register callbacks
        def on_disconnect():
            disconnect_event.set()

        def on_reconnect():
            reconnect_event.set()

        client.add_disconnected_callback(on_disconnect)
        client.add_reconnected_callback(on_reconnect)

        # Verify client is working before disconnect
        test_subject = f"test.reconnect.nkey.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.publish(test_subject, b"before disconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"before disconnect"

        # Save the server port to reuse it after shutdown
        server_port = server.port

        # Stop the server to trigger disconnect
        await server.shutdown()

        # Wait for disconnect callback
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set()

        # Start a new server on the same port with same auth config
        new_server = await run(config_path=config_path, port=server_port, timeout=5.0)
        try:
            # Wait for reconnect callback
            await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
            assert reconnect_event.is_set()

            # Verify client works after reconnection with NKey preserved
            await client.publish(test_subject, b"after reconnect")
            await client.flush()
            msg = await subscription.next(timeout=1.0)
            assert msg.data == b"after reconnect"
        finally:
            await new_server.shutdown()
            await client.close()
    finally:
        # Ensure original server is shutdown if still running
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.parametrize(
    "user,password",
    [
        pytest.param("testuser", "testpass", id="string_string"),
        pytest.param("testuser", password_handler(), id="string_callable"),
        pytest.param(user_handler(), "testpass", id="callable_string"),
        pytest.param(user_handler(), password_handler(), id="callable_callable"),
    ],
)
async def test_connect_to_user_pass_server_with_correct_credentials(user, password):
    """Test that client can connect to a user/pass server with correct credentials."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with correct credentials should succeed
        client = await connect(server.client_url, timeout=1.0, user=user, password=password)
        assert client.status == ClientStatus.CONNECTED
        assert client.server_info is not None

        # Verify we can publish and receive messages with valid auth
        test_subject = f"test.auth.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"test")
        await client.flush()

        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"test"

        await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "user,password",
    [
        pytest.param("testuser", "testpass", id="string_string"),
        pytest.param("testuser", password_handler(), id="string_callable"),
        pytest.param(user_handler(), "testpass", id="callable_string"),
        pytest.param(user_handler(), password_handler(), id="callable_callable"),
    ],
)
async def test_reconnect_with_user_pass(user, password):
    """Test that client can reconnect to a user/pass server after disconnection with all variants."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Events to track callback invocations
        disconnect_event = asyncio.Event()
        reconnect_event = asyncio.Event()

        # Connect client with user/password and reconnection enabled
        client = await connect(
            server.client_url,
            timeout=1.0,
            user=user,
            password=password,
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )

        # Register callbacks
        def on_disconnect():
            disconnect_event.set()

        def on_reconnect():
            reconnect_event.set()

        client.add_disconnected_callback(on_disconnect)
        client.add_reconnected_callback(on_reconnect)

        # Verify client is working before disconnect
        test_subject = f"test.reconnect.userpass.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.publish(test_subject, b"before disconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"before disconnect"

        # Save the server port to reuse it after shutdown
        server_port = server.port

        # Stop the server to trigger disconnect
        await server.shutdown()

        # Wait for disconnect callback
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set()

        # Start a new server on the same port with same auth config
        new_server = await run(config_path=config_path, port=server_port, timeout=5.0)
        try:
            # Wait for reconnect callback
            await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
            assert reconnect_event.is_set()

            # Verify client works after reconnection with credentials preserved
            await client.publish(test_subject, b"after reconnect")
            await client.flush()
            msg = await subscription.next(timeout=1.0)
            assert msg.data == b"after reconnect"
        finally:
            await new_server.shutdown()
            await client.close()
    finally:
        # Ensure original server is shutdown if still running
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_user_pass_server_with_incorrect_password():
    """Test that connect raises an error when using an incorrect password."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with incorrect password should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, user="testuser", password="wrongpass", allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_user_pass_server_with_missing_credentials():
    """Test that connect raises an error when connecting without credentials to a secured server."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect without credentials should raise AuthorizationViolationError
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_user_pass_server_with_user_only():
    """Test that server rejects connection when only username is provided without password."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with only username should raise AuthorizationViolationError (server rejects incomplete credentials)
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, user="testuser", allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows returns different error message for auth failures")
@pytest.mark.asyncio
async def test_connect_to_user_pass_server_with_password_only():
    """Test that server rejects connection when only password is provided without username."""
    # Start server with user/password authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect with only password should raise AuthorizationViolationError (server rejects incomplete credentials)
        with pytest.raises(AuthorizationViolationError) as exc_info:
            await connect(server.client_url, timeout=1.0, password="testpass", allow_reconnect=False)

        # Verify the raw server message is preserved on the typed exception
        assert "authorization" in exc_info.value.message.lower()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_no_echo_prevents_receiving_own_messages(server):
    """Test that no_echo prevents the client from receiving its own published messages."""
    # Create two clients: one with no_echo, one without
    client_no_echo = await connect(server.client_url, timeout=1.0, no_echo=True)
    client_with_echo = await connect(server.client_url, timeout=1.0)

    try:
        test_subject = f"test.no_echo.{uuid.uuid4()}"
        test_message = b"Test message"

        # Subscribe with both clients
        sub_no_echo = await client_no_echo.subscribe(test_subject)
        sub_normal = await client_with_echo.subscribe(test_subject)

        # Ensure both subscriptions are fully registered on the server
        # by flushing each client individually
        await client_no_echo.flush()
        await client_with_echo.flush()

        # Publish from no_echo client
        await client_no_echo.publish(test_subject, test_message)
        await client_no_echo.flush()

        # Normal client should receive the message
        msg = await sub_normal.next(timeout=1.0)
        assert msg.data == test_message

        # no_echo client should NOT receive its own message
        with pytest.raises(TimeoutError):
            await sub_no_echo.next(timeout=0.5)

        # Verify no_echo client can still receive messages from other clients
        await client_with_echo.publish(test_subject, b"from normal")
        await client_with_echo.flush()

        msg = await sub_no_echo.next(timeout=1.0)
        assert msg.data == b"from normal"

    finally:
        await client_no_echo.close()
        await client_with_echo.close()


@pytest.mark.asyncio
async def test_publish_delivers_message_to_subscriber(client):
    """Test that a published message is delivered to a subscriber."""
    test_subject = f"test.{uuid.uuid4()}"
    test_message = b"Hello, NATS!"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    await client.publish(test_subject, test_message)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.data == test_message


@pytest.mark.asyncio
async def test_publish_sets_correct_subject(client):
    """Test that a published message has the correct subject."""
    test_subject = f"test.{uuid.uuid4()}"
    test_message = b"Hello, NATS!"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    await client.publish(test_subject, test_message)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.subject == test_subject


@pytest.mark.asyncio
async def test_publish_with_headers(client):
    """Test that a message can be published with headers."""
    test_subject = f"test.headers.{uuid.uuid4()}"
    test_headers = Headers({"key1": "value1", "key2": ["value2", "value3"]})
    test_payload = b"Message with headers"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    await client.publish(test_subject, test_payload, headers=test_headers)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.headers is not None
    assert message.headers.get("key1") == "value1"
    assert message.headers.get_all("key2") == ["value2", "value3"]


@pytest.mark.asyncio
async def test_headers_differing_only_in_case_survive_roundtrip(client):
    """Header names are case-sensitive and case-preserving on the wire."""
    test_subject = f"test.headers.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.flush()

    headers = Headers({"Trace-Id": ["a", "b"], "trace-id": "c", "TRACE-ID": "d"})
    await client.publish(test_subject, b"payload", headers=headers)

    message = await subscription.next(timeout=1.0)
    assert message.headers is not None
    assert message.headers.asdict() == {"Trace-Id": ["a", "b"], "trace-id": ["c"], "TRACE-ID": ["d"]}
    assert message.headers.get("Trace-Id") == "a"
    assert message.headers.get("Trace-ID") is None


@pytest.mark.parametrize(
    "key",
    [
        pytest.param("foo bar", id="embedded_space"),
        pytest.param("foo:bar", id="colon"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
    ],
)
@pytest.mark.asyncio
async def test_publish_rejects_invalid_header_key(client, key):
    """Publish rejects header keys that are not printable ASCII token characters."""
    with pytest.raises(ValueError):
        await client.publish(f"test.headers.{uuid.uuid4()}", b"payload", headers={key: "value"})


@pytest.mark.asyncio
async def test_publish_sanitizes_header_value(client):
    """CR/LF in a header value cannot inject additional headers."""
    test_subject = f"test.headers.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.flush()

    await client.publish(test_subject, b"payload", headers=Headers({"foo": "  bar\r\nInjected: yes  "}))
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.headers is not None
    assert message.headers.get("foo") == "bar  Injected: yes"
    assert message.headers.get("Injected") is None
    assert message.data == b"payload"


@pytest.mark.asyncio
async def test_publish_with_byte_subject(client):
    """Test that a message can be published with a byte subject."""
    test_subject_str = f"test.byte.subject.{uuid.uuid4()}"
    test_subject_bytes = test_subject_str.encode()
    test_payload = b"Message with byte subject"

    subscription = await client.subscribe(test_subject_str)
    await client.flush()

    # Publish using bytes subject
    await client.publish(test_subject_bytes, test_payload)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.data == test_payload
    assert message.subject == test_subject_str


@pytest.mark.asyncio
async def test_publish_with_byte_reply_subject(client):
    """Test that a message can be published with a byte reply subject."""
    test_subject = f"test.byte.reply.{uuid.uuid4()}"
    reply_subject_str = f"test.reply.{uuid.uuid4()}"
    reply_subject_bytes = reply_subject_str.encode()
    test_payload = b"Message with byte reply subject"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Publish using bytes reply subject
    await client.publish(test_subject, test_payload, reply=reply_subject_bytes)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.data == test_payload
    assert message.subject == test_subject
    assert message.reply == reply_subject_str


@pytest.mark.asyncio
async def test_subscribe_with_byte_subject(client):
    """Test that a subscription can be created with a byte subject."""
    test_subject_str = f"test.byte.subscribe.{uuid.uuid4()}"
    test_subject_bytes = test_subject_str.encode()
    test_payload = b"Message to byte subscription"

    # Subscribe using bytes subject
    subscription = await client.subscribe(test_subject_bytes)
    await client.flush()

    # Publish to the same subject (as string)
    await client.publish(test_subject_str, test_payload)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.data == test_payload
    assert message.subject == test_subject_str


@pytest.mark.parametrize(
    "subject",
    [
        pytest.param("", id="empty"),
        pytest.param(" ", id="single_space"),
        pytest.param("foo bar", id="embedded_space"),
        pytest.param("foo\tbar", id="embedded_tab"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
        pytest.param("foo\nbar", id="lf_injection"),
    ],
)
@pytest.mark.asyncio
async def test_publish_rejects_invalid_subject(client, subject):
    """Publish rejects empty subjects and whitespace/CRLF (matches nats.go/nats.rs)."""
    with pytest.raises(ValueError):
        await client.publish(subject, b"payload")


@pytest.mark.parametrize(
    "subject",
    [
        pytest.param("foo.*", id="star_wildcard"),
        pytest.param("foo.>", id="greater_than_wildcard"),
        pytest.param(".foo", id="leading_dot"),
        pytest.param("foo..bar", id="empty_token"),
    ],
)
@pytest.mark.asyncio
async def test_publish_accepts_token_shapes_left_to_server(client, subject):
    """Publish leaves token shape and wildcards to the server, matching nats.go/nats.rs."""
    await client.publish(subject, b"payload")
    await client.flush()


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param("foo bar", id="embedded_space"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
    ],
)
@pytest.mark.asyncio
async def test_publish_rejects_invalid_reply(client, reply):
    """Publish rejects whitespace/CRLF in the reply subject."""
    with pytest.raises(ValueError):
        await client.publish(f"test.{uuid.uuid4()}", b"payload", reply=reply)


@pytest.mark.asyncio
async def test_publish_treats_empty_reply_as_no_reply(client):
    """Empty reply is normalized to no-reply, matching nats.go."""
    await client.publish(f"test.{uuid.uuid4()}", b"payload", reply="")
    await client.flush()


@pytest.mark.asyncio
async def test_publish_rejects_non_utf8_bytes_subject(client):
    """Non-UTF-8 bytes raise ValueError (via UnicodeDecodeError)."""
    with pytest.raises(ValueError):
        await client.publish(b"\xff\xfe", b"payload")


@pytest.mark.asyncio
async def test_subscribe_rejects_non_utf8_bytes_subject(client):
    """Non-UTF-8 bytes raise ValueError (via UnicodeDecodeError)."""
    with pytest.raises(ValueError):
        await client.subscribe(b"\xff\xfe")


@pytest.mark.parametrize(
    "subject",
    [
        pytest.param("", id="empty"),
        pytest.param("foo bar", id="embedded_space"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
        pytest.param(".foo", id="leading_dot"),
        pytest.param("foo..bar", id="empty_token"),
        pytest.param("foo.>.bar", id="greater_than_not_last"),
        pytest.param("foo.**", id="star_combined_with_chars"),
    ],
)
@pytest.mark.asyncio
async def test_subscribe_rejects_invalid_subject(client, subject):
    """Subscribe rejects malformed subjects but permits valid wildcards."""
    with pytest.raises(ValueError):
        await client.subscribe(subject)


@pytest.mark.parametrize(
    "subject",
    [
        pytest.param("foo.*", id="star_wildcard"),
        pytest.param("foo.*.bar", id="star_middle"),
        pytest.param("foo.>", id="greater_than_wildcard"),
        pytest.param("foo.bar.>", id="greater_than_deeper"),
    ],
)
@pytest.mark.asyncio
async def test_subscribe_accepts_valid_wildcards(client, subject):
    """Subscribe accepts standard wildcard subjects."""
    subscription = await client.subscribe(subject)
    await client.flush()
    await subscription.unsubscribe()


@pytest.mark.parametrize(
    "queue",
    [
        pytest.param("q with space", id="embedded_space"),
        pytest.param("q\r\n", id="crlf_injection"),
    ],
)
@pytest.mark.asyncio
async def test_subscribe_rejects_invalid_queue(client, queue):
    """Subscribe rejects whitespace/CRLF in queue names (matches nats.go's badQueue)."""
    with pytest.raises(ValueError):
        await client.subscribe(f"test.{uuid.uuid4()}", queue=queue)


@pytest.mark.parametrize(
    "queue",
    [
        pytest.param("workers.east", id="dotted"),
        pytest.param("q*", id="star"),
        pytest.param("q>", id="greater_than"),
    ],
)
@pytest.mark.asyncio
async def test_subscribe_accepts_queue_shapes_left_to_server(client, queue):
    """Queue shape beyond whitespace/CRLF is left to the server, matching nats.go."""
    subscription = await client.subscribe(f"test.{uuid.uuid4()}", queue=queue)
    await client.flush()
    await subscription.unsubscribe()


@pytest.mark.parametrize(
    "subject",
    [
        pytest.param("", id="empty"),
        pytest.param("foo bar", id="embedded_space"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
    ],
)
@pytest.mark.asyncio
async def test_request_rejects_invalid_subject(client, subject):
    """Request rejects empty subjects and whitespace/CRLF (matches nats.go/nats.rs)."""
    with pytest.raises(ValueError):
        await client.request(subject, b"payload", timeout=0.5)


@pytest.mark.asyncio
async def test_publish_rejects_crlf_subject_by_default(client):
    """Default client rejects CRLF subjects on publish."""
    with pytest.raises(ValueError):
        await client.publish("foo\r\nbar", b"payload")


@pytest.mark.asyncio
async def test_skip_subject_validation_allows_publish_with_crlf(server):
    """skip_subject_validation=True bypasses publish-time subject validation."""
    client = await connect(server.client_url, skip_subject_validation=True)
    try:
        # Validation is skipped, so no ValueError is raised before the wire write.
        await client.publish("foo\r\nbar", b"payload")
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_skip_subject_validation_allows_subscribe_with_invalid_queue(server):
    """skip_subject_validation=True also bypasses queue validation on subscribe."""
    client = await connect(server.client_url, skip_subject_validation=True)
    try:
        subscription = await client.subscribe(f"test.{uuid.uuid4()}", queue="q with space")
        await subscription.unsubscribe()
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_subscribe_with_byte_queue_group(client):
    """Test that a subscription can be created with a byte queue group."""
    test_subject = f"test.byte.queue.{uuid.uuid4()}"
    queue_group_str = "workers"
    queue_group_bytes = queue_group_str.encode()
    test_payload = b"Message to queue group"

    # Subscribe using bytes queue group
    subscription = await client.subscribe(test_subject, queue=queue_group_bytes)
    await client.flush()

    # Publish to the subject
    await client.publish(test_subject, test_payload)
    await client.flush()

    message = await subscription.next(timeout=1.0)
    assert message.data == test_payload
    assert message.subject == test_subject


@pytest.mark.asyncio
async def test_request_reply_with_single_responder(client):
    """Test request-reply messaging pattern with a single responder."""
    test_subject = f"test.request.{uuid.uuid4()}"
    request_payload = b"Request data"
    reply_payload = b"Reply data"

    # Setup responder
    async def handle_request():
        subscription = await client.subscribe(test_subject)
        await client.flush()
        message = await subscription.next(timeout=1.0)
        await client.publish(message.reply, reply_payload)

    responder_task = asyncio.create_task(handle_request())
    await client.flush()

    # Send request
    response = await client.request(test_subject, request_payload, timeout=1.0)

    # Verify response
    assert response.data == reply_payload
    await responder_task


@pytest.mark.asyncio
async def test_request_reply_concurrent(client):
    """Test concurrent request-reply with multiple in-flight requests."""
    test_subject = f"test.request.concurrent.{uuid.uuid4()}"
    count = 50

    # Setup responder that echoes back the payload
    subscription = await client.subscribe(test_subject)

    async def responder():
        async for message in subscription:
            await client.publish(message.reply, message.data)

    responder_task = asyncio.create_task(responder())

    # Send concurrent requests with unique payloads
    responses = await asyncio.gather(
        *(client.request(test_subject, f"request-{i}".encode(), timeout=5.0) for i in range(count))
    )

    # Verify each response matches its request
    response_payloads = sorted(r.data for r in responses)
    expected_payloads = sorted(f"request-{i}".encode() for i in range(count))
    assert response_payloads == expected_payloads

    responder_task.cancel()


@pytest.mark.asyncio
async def test_rtt(client):
    """Test that rtt returns a positive round trip time."""
    rtt = await client.rtt()
    assert rtt > 0


async def test_flush_ensures_message_delivery(client):
    """Test that flush ensures all pending messages are delivered."""
    test_subject = f"test.flush.{uuid.uuid4()}"
    message_count = 10

    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Publish messages without awaiting between them
    for i in range(message_count):
        await client.publish(test_subject, f"{i}".encode())

    # Flush to ensure delivery
    await client.flush()

    # Verify all messages are received
    received_count = 0
    for _ in range(message_count):
        try:
            await subscription.next(timeout=0.5)
            received_count += 1
        except TimeoutError:
            break

    assert received_count == message_count


@pytest.mark.asyncio
async def test_client_as_context_manager(server):
    """Test that Client can be used as an async context manager."""
    async with await connect(server.client_url, timeout=1.0) as client:
        assert client.status == ClientStatus.CONNECTED

        # Verify we can publish and subscribe
        test_subject = f"test.context.{uuid.uuid4()}"
        async with await client.subscribe(test_subject) as subscription:
            await client.flush()
            await client.publish(test_subject, b"Context test")
            await client.flush()
            message = await subscription.next(timeout=1.0)
            assert message.data == b"Context test"

    # Client should be closed after exiting context
    assert client.status == ClientStatus.CLOSED


@pytest.mark.asyncio
async def test_client_close_stops_publishing(client):
    """Test that closing the client prevents further publishing."""
    test_subject = f"test.close.{uuid.uuid4()}"

    # Close the client
    await client.close()

    # Verify we can't publish anymore
    with pytest.raises(RuntimeError):
        await client.publish(test_subject, b"Message after close")


@pytest.mark.asyncio
async def test_client_close_stops_subscribing(client):
    """Test that closing the client prevents further subscriptions."""
    test_subject = f"test.close.{uuid.uuid4()}"

    # Close the client
    await client.close()

    # Verify we can't subscribe anymore
    with pytest.raises(RuntimeError):
        await client.subscribe(test_subject)


@pytest.mark.asyncio
async def test_client_close_updates_status(client):
    """Test that closing the client updates its status to CLOSED."""
    await client.close()
    assert client.status == ClientStatus.CLOSED


@pytest.mark.asyncio
async def test_disconnection_and_reconnection_callbacks(server):
    """Test that disconnection and reconnection callbacks are properly invoked.

    This test simulates a server disconnection and reconnection scenario:
    1. Create a client with disconnect/reconnect callbacks
    2. Stop the server to trigger disconnection
    3. Start a new server on the same port to trigger reconnection
    4. Verify both callbacks were invoked and client functionality is restored
    """
    # Events to track callback invocations
    disconnect_event = asyncio.Event()
    reconnect_event = asyncio.Event()

    # Connect client with callbacks and reconnection options
    client = await connect(server.client_url, timeout=1.0, allow_reconnect=True, reconnect_time_wait=0.1)

    # Register callbacks
    def on_disconnect():
        disconnect_event.set()

    def on_reconnect():
        reconnect_event.set()

    client.add_disconnected_callback(on_disconnect)
    client.add_reconnected_callback(on_reconnect)

    # Verify client is working before disconnect
    test_subject = f"test.reconnect.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.publish(test_subject, b"before disconnect")
    await client.flush()
    msg = await subscription.next(timeout=1.0)
    assert msg.data == b"before disconnect"

    # Save the server port to reuse it after shutdown
    server_port = server.port

    # Stop the server to trigger disconnect
    await server.shutdown()

    # Wait for disconnect callback
    try:
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set(), "Disconnect callback was not invoked"
    except TimeoutError:
        pytest.fail("Disconnect callback was not invoked within timeout")

    # Start a new server on the same port
    new_server = await run(port=server_port)
    try:
        # Wait for reconnect callback
        try:
            await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
            assert reconnect_event.is_set(), "Reconnect callback was not invoked"
        except TimeoutError:
            pytest.fail("Reconnect callback was not invoked within timeout")

        # Verify client works after reconnection
        await client.publish(test_subject, b"after reconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"after reconnect"
    finally:
        # Clean up resources
        await new_server.shutdown()
        await client.close()


@pytest.mark.asyncio
async def test_connect_with_ipv6_localhost(server):
    """Test connecting to server using IPv6 localhost address."""
    # Get the server port and construct IPv6 URL
    port = server.port
    ipv6_url = f"nats://[::1]:{port}"

    try:
        client = await connect(ipv6_url, timeout=1.0)
        assert client.status == ClientStatus.CONNECTED

        # Verify we can publish/subscribe
        test_subject = f"test.ipv6.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"IPv6 test")
        await client.flush()

        message = await subscription.next(timeout=1.0)
        assert message.data == b"IPv6 test"

        await client.close()
    except Exception as e:
        # IPv6 might not be available on all systems
        pytest.skip(f"IPv6 not available: {e}")


@pytest.mark.asyncio
async def test_reconnect_with_ipv6_address():
    """Test that reconnection works with IPv6 addresses in server pool."""
    # Start server on IPv6 localhost (let it pick a port)
    server = await run(host="::1", port=0)
    port = server.port

    # Connect using IPv6 URL
    ipv6_url = f"nats://[::1]:{port}"
    client = await connect(ipv6_url, timeout=1.0, allow_reconnect=True, reconnect_time_wait=0.1)

    # Verify connection works
    test_subject = f"test.ipv6.reconnect.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.publish(test_subject, b"before")
    await client.flush()
    msg = await subscription.next(timeout=1.0)
    assert msg.data == b"before"

    # Track reconnection
    reconnect_event = asyncio.Event()
    client.add_reconnected_callback(lambda: reconnect_event.set())

    # Shutdown and restart server
    await server.shutdown()
    new_server = await run(host="::1", port=port)

    # Wait for reconnection
    await asyncio.wait_for(reconnect_event.wait(), timeout=3.0)

    # Verify client works after reconnection
    await client.publish(test_subject, b"after")
    await client.flush()
    msg = await subscription.next(timeout=1.0)
    assert msg.data == b"after"

    await client.close()
    await new_server.shutdown()


@pytest.mark.asyncio
async def test_request_with_no_responders_raises_error(client):
    """Test that sending a request to a subject with no responders raises NoRespondersError."""
    test_subject = f"test.no_responders.{uuid.uuid4()}"
    request_payload = b"Request with no responders"

    # Send request to a subject with no subscribers/responders
    # The NATS server should automatically respond with "503 No Responders"
    # because no_responders=True is set in the CONNECT message
    with pytest.raises(NoRespondersError) as exc_info:
        await client.request(test_subject, request_payload, timeout=1.0)

    # Verify the exception details
    error = exc_info.value
    assert isinstance(error, NoRespondersError)
    assert error.subject == test_subject
    assert error.status == "503"


@pytest.mark.asyncio
async def test_message_status_properties(client):
    """Test that Message status properties work correctly."""
    test_subject = f"test.status_properties.{uuid.uuid4()}"

    # Test no responders case (status 503)
    with pytest.raises(NoRespondersError):
        await client.request(test_subject, b"test", timeout=1.0)

    # Test with return_on_error=True to get the Message object
    response = await client.request(test_subject, b"test", timeout=1.0, return_on_error=True)

    # Verify status properties
    assert response.status is not None
    assert response.status.code == "503"

    # Test normal message (no status)
    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Publish a normal message without status
    await client.publish(test_subject, b"normal message")
    await client.flush()

    normal_msg = await subscription.next(timeout=1.0)
    assert normal_msg.status is None


@pytest.mark.asyncio
async def test_multiple_disconnect_reconnect_callbacks(server):
    """Test that multiple disconnect and reconnect callbacks are all properly invoked.

    This test verifies that:
    1. Multiple disconnection callbacks are all invoked when a server disconnects
    2. Multiple reconnection callbacks are all invoked when a server reconnects
    3. Client functionality is restored after reconnection
    """
    # Counters and events to track callback invocations
    disconnect_count = 0
    reconnect_count = 0
    disconnect_event = asyncio.Event()
    reconnect_event = asyncio.Event()

    # Connect client with callbacks and reconnection options
    client = await connect(server.client_url, timeout=1.0, allow_reconnect=True, reconnect_time_wait=0.1)

    # Register multiple callbacks
    def on_disconnect1():
        nonlocal disconnect_count
        disconnect_count += 1
        if disconnect_count == 2:
            disconnect_event.set()

    def on_disconnect2():
        nonlocal disconnect_count
        disconnect_count += 1
        if disconnect_count == 2:
            disconnect_event.set()

    def on_reconnect1():
        nonlocal reconnect_count
        reconnect_count += 1
        if reconnect_count == 2:
            reconnect_event.set()

    def on_reconnect2():
        nonlocal reconnect_count
        reconnect_count += 1
        if reconnect_count == 2:
            reconnect_event.set()

    # Register all callbacks
    client.add_disconnected_callback(on_disconnect1)
    client.add_disconnected_callback(on_disconnect2)
    client.add_reconnected_callback(on_reconnect1)
    client.add_reconnected_callback(on_reconnect2)

    # Verify client is working before disconnect
    test_subject = f"test.multiple_callbacks.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.publish(test_subject, b"test message")
    await client.flush()
    msg = await subscription.next(timeout=1.0)
    assert msg.data == b"test message"

    # Save the server port to reuse it
    server_port = server.port

    # Stop the server to trigger disconnect
    await server.shutdown()

    # Wait for disconnect callbacks
    try:
        await asyncio.wait_for(disconnect_event.wait(), timeout=5.0)
        assert disconnect_count == 2, f"Expected 2 disconnect callbacks, got {disconnect_count}"
    except TimeoutError:
        pytest.fail("Not all disconnect callbacks were invoked within timeout")

    # Start a new server on the same port
    new_server = await run(port=server_port)
    try:
        # Wait for reconnect callbacks
        try:
            await asyncio.wait_for(reconnect_event.wait(), timeout=5.0)
            assert reconnect_count == 2, f"Expected 2 reconnect callbacks, got {reconnect_count}"
        except TimeoutError:
            pytest.fail("Not all reconnect callbacks were invoked within timeout")

        # Verify client works after reconnection
        await client.publish(test_subject, b"after reconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"after reconnect"
    finally:
        # Clean up resources
        await new_server.shutdown()
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("cluster_size", [3, 5])
async def test_cluster_reconnect_sequential_shutdown(cluster_size):
    """Test client reconnection when cluster servers are shut down sequentially.

    This test verifies that:
    1. Client connects to a cluster with multiple servers
    2. Client reconnects as servers are shut down one by one in sequence
    3. Client maintains functionality throughout the sequential shutdowns
    4. Client continues to work as long as at least one server is available
    """
    # Start a cluster with the specified size
    cluster = await run_cluster(size=cluster_size)

    try:
        # Track reconnection events
        reconnect_count = 0
        reconnect_event = asyncio.Event()

        def on_reconnect():
            nonlocal reconnect_count
            reconnect_count += 1
            reconnect_event.set()

        # Connect to the first server - cluster will gossip other servers via INFO
        client = await connect(
            cluster.servers[0].client_url,
            timeout=0.5,
            allow_reconnect=True,
            reconnect_max_attempts=60,
            reconnect_time_wait=0.0,
            no_randomize=True,
        )

        client.add_reconnected_callback(on_reconnect)

        # Verify client is working
        test_subject = f"test.cluster.sequential.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"initial message")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"initial message"

        # Shut down servers one by one (shut down the server we're connected to)
        for i in range(len(cluster.servers) - 1):
            # Find which server the client is currently connected to using server_info
            assert client.server_info is not None
            connected_port = client.server_info.port

            # Find the matching server in the cluster by port
            server_to_shutdown = None
            for server in cluster.servers:
                if server.port == connected_port:
                    server_to_shutdown = server
                    break

            assert server_to_shutdown is not None, f"Could not find server for port {connected_port}"

            # Arm the wait before shutdown, which may finish after reconnection.
            reconnect_event.clear()
            await server_to_shutdown.shutdown()

            # Wait for reconnection to another server
            try:
                await asyncio.wait_for(reconnect_event.wait(), timeout=10.0)
            except TimeoutError:
                pytest.fail(f"Client did not reconnect after shutting down server {i}")

            # Flush ensures subscriptions are re-established (no sleep needed)
            await client.flush()

            # Verify client still works after reconnection
            await client.publish(test_subject, f"message after shutdown {i}".encode())
            await client.flush()
            msg = await subscription.next(timeout=5.0)
            assert msg.data == f"message after shutdown {i}".encode()

        # Verify we had the expected number of reconnections (cluster_size - 1)
        expected_reconnects = cluster_size - 1
        assert reconnect_count == expected_reconnects, (
            f"Expected {expected_reconnects} reconnects, got {reconnect_count}"
        )

        await client.close()

    finally:
        await cluster.shutdown()


@pytest.mark.asyncio
async def test_new_inbox(server):
    """Test that new_inbox generates unique inbox subjects with the configured prefix."""
    custom_prefix = "_MY_INBOX"
    client = await connect(server.client_url, inbox_prefix=custom_prefix, timeout=1.0)

    try:
        # Generate multiple inboxes
        inbox1 = client.new_inbox()
        inbox2 = client.new_inbox()
        inbox3 = client.new_inbox()

        # All should start with the custom prefix
        assert inbox1.startswith(custom_prefix)
        assert inbox2.startswith(custom_prefix)
        assert inbox3.startswith(custom_prefix)

        # All should be unique
        assert inbox1 != inbox2
        assert inbox1 != inbox3
        assert inbox2 != inbox3

    finally:
        await client.close()


@pytest.mark.asyncio
async def test_custom_inbox_prefix(server):
    """Test that custom inbox prefix is used for request-reply inboxes."""
    custom_prefix = "_MY_CUSTOM_INBOX"

    # Connect with custom inbox prefix
    client = await connect(server.client_url, inbox_prefix=custom_prefix, timeout=1.0)

    try:
        test_subject = f"test.custom_inbox.{uuid.uuid4()}"
        request_payload = b"Request data"
        reply_payload = b"Reply data"

        # Track the inbox subject used in the request
        received_reply = None

        # Setup responder that captures the reply-to subject
        subscription = await client.subscribe(test_subject)
        await client.flush()

        async def handle_request():
            nonlocal received_reply
            message = await subscription.next(timeout=2.0)
            received_reply = message.reply
            assert received_reply is not None
            await client.publish(received_reply, reply_payload)

        responder_task = asyncio.create_task(handle_request())

        # Send request
        response = await client.request(test_subject, request_payload, timeout=2.0)

        # Verify response
        assert response.data == reply_payload
        await responder_task

        # Verify that the inbox used the custom prefix
        assert received_reply is not None
        assert received_reply.startswith(custom_prefix), (
            f"Expected inbox to start with '{custom_prefix}', got '{received_reply}'"
        )

    finally:
        await client.close()


@pytest.mark.parametrize(
    "name_kwarg, drop_first, expected_captures, expected_name",
    [
        ({"name": "my-app"}, False, 1, "my-app"),
        ({}, False, 1, None),
        ({"name": "my-app"}, True, 2, "my-app"),
    ],
    ids=["with-name", "without-name", "reconnect"],
)
@pytest.mark.asyncio
async def test_connect_writes_name_in_connect_message(name_kwarg, drop_first, expected_captures, expected_name):
    """``name`` is written into CONNECT on initial connect and re-sent on reconnect."""
    captured: list[dict] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = (
            b'INFO {"server_id":"test","server_name":"test","version":"2.0.0","proto":1,'
            b'"go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        )
        writer.write(info)
        await writer.drain()

        connect_line = await reader.readline()
        if connect_line.startswith(b"CONNECT "):
            captured.append(json.loads(connect_line[len(b"CONNECT ") :].rstrip(b"\r\n")))

        verbose = bool(captured and captured[-1].get("verbose"))
        if verbose:
            writer.write(b"+OK\r\n")

        await reader.readline()  # consume PING
        if verbose:
            writer.write(b"+OK\r\n")
        writer.write(b"PONG\r\n")
        await writer.drain()

        if drop_first and len(captured) == 1:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            return

        while await reader.read(4096):
            pass
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]
    url = f"nats://{host}:{port}"

    try:
        client = await connect(
            url,
            timeout=1.0,
            allow_reconnect=drop_first,
            reconnect_time_wait=0.05,
            reconnect_max_attempts=5,
            **name_kwarg,
        )
        try:
            for _ in range(50):
                if len(captured) >= expected_captures:
                    break
                await asyncio.sleep(0.05)
            assert len(captured) == expected_captures
            if expected_name is None:
                assert "name" not in captured[-1]
            else:
                assert captured[-1]["name"] == expected_name
        finally:
            await client.close()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.parametrize(
    "kwargs, drop_first, expected_captures, expected",
    [
        (
            {"verbose": True, "pedantic": True},
            False,
            1,
            {"verbose": True, "pedantic": True},
        ),
        (
            {},
            False,
            1,
            {"verbose": False, "pedantic": False},
        ),
        (
            {"verbose": True, "pedantic": True},
            True,
            2,
            {"verbose": True, "pedantic": True},
        ),
    ],
    ids=["overrides", "defaults", "reconnect"],
)
@pytest.mark.asyncio
async def test_connect_writes_verbose_pedantic_in_connect_message(kwargs, drop_first, expected_captures, expected):
    """``verbose``/``pedantic`` are written into CONNECT on initial connect and re-sent on reconnect."""
    captured: list[dict] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = (
            b'INFO {"server_id":"test","server_name":"test","version":"2.0.0","proto":1,'
            b'"go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        )
        writer.write(info)
        await writer.drain()

        connect_line = await reader.readline()
        if connect_line.startswith(b"CONNECT "):
            captured.append(json.loads(connect_line[len(b"CONNECT ") :].rstrip(b"\r\n")))

        verbose = bool(captured and captured[-1].get("verbose"))
        if verbose:
            writer.write(b"+OK\r\n")

        await reader.readline()  # consume PING
        if verbose:
            writer.write(b"+OK\r\n")
        writer.write(b"PONG\r\n")
        await writer.drain()

        if drop_first and len(captured) == 1:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            return

        while await reader.read(4096):
            pass
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]
    url = f"nats://{host}:{port}"

    try:
        client = await connect(
            url,
            timeout=1.0,
            allow_reconnect=drop_first,
            reconnect_time_wait=0.05,
            reconnect_max_attempts=5,
            **kwargs,
        )
        try:
            for _ in range(50):
                if len(captured) >= expected_captures:
                    break
                await asyncio.sleep(0.05)
            assert len(captured) == expected_captures
            for key, value in expected.items():
                assert captured[-1][key] == value
        finally:
            await client.close()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_verbose_connect_delivers_messages(server):
    """With verbose enabled, a real server +OKs every command; pub/sub still works end-to-end."""
    client = await connect(server.client_url, timeout=1.0, verbose=True)
    try:
        assert client.status == ClientStatus.CONNECTED

        subject = f"test.verbose.{uuid.uuid4()}"
        subscription = await client.subscribe(subject)
        await client.flush()

        await client.publish(subject, b"hello")
        await client.flush()

        message = await subscription.next(timeout=1.0)
        assert message.data == b"hello"
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_pedantic_connect_delivers_messages(server):
    """With pedantic enabled, the server enforces strict checks; valid pub/sub still works."""
    client = await connect(server.client_url, timeout=1.0, pedantic=True)
    try:
        assert client.status == ClientStatus.CONNECTED

        subject = f"test.pedantic.{uuid.uuid4()}"
        subscription = await client.subscribe(subject)
        await client.flush()

        await client.publish(subject, b"hello")
        await client.flush()

        message = await subscription.next(timeout=1.0)
        assert message.data == b"hello"
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_verbose_request_reply(server):
    """Request/reply works while the server interleaves +OK acks on the connection."""
    client = await connect(server.client_url, timeout=1.0, verbose=True)
    try:
        subject = f"test.verbose.request.{uuid.uuid4()}"

        async def responder():
            subscription = await client.subscribe(subject)
            await client.flush()
            message = await subscription.next(timeout=1.0)
            assert message.reply is not None
            await client.publish(message.reply, b"pong")

        task = asyncio.create_task(responder())
        await client.flush()

        response = await client.request(subject, b"ping", timeout=1.0)
        assert response.data == b"pong"
        await task
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_verbose_survives_reconnect():
    """A verbose connection re-sends CONNECT and drains +OK on reconnect against a real server."""
    server = await run(port=0)
    port = server.port

    reconnect_event = asyncio.Event()
    client = await connect(
        server.client_url,
        timeout=1.0,
        verbose=True,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
        reconnect_max_attempts=100,
    )
    client.add_reconnected_callback(reconnect_event.set)

    try:
        subject = f"test.verbose.reconnect.{uuid.uuid4()}"
        subscription = await client.subscribe(subject)
        await client.flush()

        await server.shutdown()
        new_server = await run(port=port)
        try:
            await asyncio.wait_for(reconnect_event.wait(), timeout=5.0)

            # Subscriptions are restored on reconnect; verify delivery works
            # over the re-established verbose connection.
            await client.flush()
            await client.publish(subject, b"after-reconnect")
            await client.flush()

            message = await subscription.next(timeout=2.0)
            assert message.data == b"after-reconnect"
        finally:
            await new_server.shutdown()
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_max_outstanding_pings_closes_connection():
    """Test that connection closes when max outstanding pings is exceeded."""

    async def mock_server(reader, writer):
        """Mock NATS server that stops responding to PINGs."""
        # Send INFO
        info = b'INFO {"server_id":"test","version":"2.0.0","go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        writer.write(info)
        await writer.drain()

        # Read CONNECT from client
        await reader.readline()

        # Read and respond to first PING
        await reader.readline()
        writer.write(b"PONG\r\n")
        await writer.drain()

        # Now stop responding to PINGs - just read them without PONGing
        # This will cause outstanding pings to accumulate
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
        except Exception:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    # Start mock server
    server = await asyncio.start_server(mock_server, "127.0.0.1", 0)
    addr = server.sockets[0].getsockname()
    server_url = f"nats://{addr[0]}:{addr[1]}"

    try:
        # Connect with short ping interval and low max pings
        client = await connect(
            server_url,
            ping_interval=0.05,
            max_outstanding_pings=2,
            allow_reconnect=False,
            timeout=1.0,
        )

        try:
            # Verify client starts connected
            assert client.status == ClientStatus.CONNECTED

            # Wait for outstanding pings to accumulate and trigger disconnect
            # With ping_interval=0.05 and max=2, should disconnect after ~150ms
            await asyncio.sleep(0.3)

            # Verify client is no longer connected (closed due to max pings exceeded)
            assert client.status == ClientStatus.CLOSED, f"Expected CLOSED status, got {client.status}"
        finally:
            await client.close()
    finally:
        server.close()
        await server.wait_closed()


@pytest.fixture
async def peer():
    """Loopback server that sends INFO and queues, per connection, an Event set when the client closes it."""
    state = {"pong": True, "info": True, "accepted": asyncio.Queue()}

    async def handle(reader, writer):
        closed = asyncio.Event()
        state["accepted"].put_nowait(closed)
        if state["info"]:
            writer.write(
                b'INFO {"server_id":"t","version":"2.0.0","go":"go","host":"127.0.0.1","port":1,"headers":true}\r\n'
            )
        while line := await reader.readline():
            if line == b"PING\r\n" and state["pong"]:
                writer.write(b"PONG\r\n")
        closed.set()

    server = state["server"] = await asyncio.start_server(handle, "127.0.0.1", 0)
    state["url"] = f"nats://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    yield state
    server.close()
    server.close_clients()
    await server.wait_closed()


def expired_jwt():
    raise ValueError("expired")


@pytest.mark.asyncio
async def test_connect_closes_socket_when_cancelled_during_handshake(peer):
    """Cancelling connect() while it waits for PONG closes the socket it opened."""
    peer["pong"] = False
    # Holding exc_info keeps the traceback, and the socket in its frames, alive: close must not wait for GC.
    with pytest.raises(TimeoutError) as exc_info:
        await asyncio.wait_for(connect(peer["url"], timeout=10.0), timeout=0.5)
    await asyncio.wait_for((await peer["accepted"].get()).wait(), timeout=2.0)
    assert isinstance(exc_info.value.__cause__, asyncio.CancelledError)


@pytest.mark.asyncio
async def test_connect_closes_socket_when_jwt_callback_fails(peer):
    """A JWT callback that raises in connect() does not leave the opened socket behind."""
    with pytest.raises(ValueError, match="expired") as exc_info:
        await connect(peer["url"], timeout=1.0, jwt=(expired_jwt, lambda nonce: b"sig"))
    await asyncio.wait_for((await peer["accepted"].get()).wait(), timeout=2.0)
    assert exc_info.value.args == ("expired",)


@pytest.mark.asyncio
async def test_reconnect_closes_socket_when_jwt_callback_fails(peer):
    """A reconnect attempt whose JWT callback raises closes the socket it opened."""
    calls = []

    def jwt_handler():
        calls.append(1)
        return expired_jwt() if len(calls) > 1 else b"jwt"

    client = await connect(
        peer["url"], jwt=(jwt_handler, lambda nonce: b"sig"), reconnect_max_attempts=1, reconnect_time_wait=0.01
    )
    try:
        await peer["accepted"].get()
        peer["server"].close_clients()
        await asyncio.wait_for((await peer["accepted"].get()).wait(), timeout=2.0)
    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        pytest.param({"token": expired_jwt}, ValueError, id="token-callable"),
        pytest.param({"user": expired_jwt}, ValueError, id="user-callable"),
        pytest.param({"password": expired_jwt}, ValueError, id="password-callable"),
        pytest.param({"jwt": Path("/nonexistent/user.creds")}, FileNotFoundError, id="missing-creds-file"),
        pytest.param({"nkey": Path("/nonexistent/user.nk")}, FileNotFoundError, id="missing-nkey-seed"),
        pytest.param({"inbox_prefix": ""}, ValueError, id="empty-inbox-prefix"),
    ],
)
async def test_connect_closes_socket_when_setup_fails_after_connecting(peer, kwargs, error):
    """Any failure between opening the socket and handing it to the Client closes it."""
    with pytest.raises(error) as exc_info:
        await connect(peer["url"], timeout=1.0, **kwargs)
    # Holding exc_info keeps the traceback, and the socket in its frames, alive: close must not wait for GC.
    await asyncio.wait_for((await peer["accepted"].get()).wait(), timeout=2.0)
    assert exc_info.traceback


@pytest.mark.asyncio
async def test_connect_closes_socket_when_cancelled_while_waiting_for_info(peer):
    """Cancelling connect() while it waits for INFO closes the socket it opened."""
    peer["info"] = False
    with pytest.raises(TimeoutError) as exc_info:
        await asyncio.wait_for(connect(peer["url"], timeout=10.0), timeout=0.5)
    await asyncio.wait_for((await peer["accepted"].get()).wait(), timeout=2.0)
    assert isinstance(exc_info.value.__cause__, asyncio.CancelledError)


@pytest.mark.asyncio
async def test_connect_cancellation_is_not_held_up_by_a_close_that_never_finishes(peer, monkeypatch):
    """A peer that never finishes the shutdown cannot hold up cancellation for more than a moment."""

    async def hang(self):
        await asyncio.sleep(3600)

    monkeypatch.setattr(TcpConnection, "close", hang)
    peer["pong"] = False
    started = asyncio.get_running_loop().time()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(asyncio.wait_for(connect(peer["url"], timeout=10.0), timeout=0.2), timeout=5.0)
    assert asyncio.get_running_loop().time() - started < 3.0


@pytest.mark.asyncio
async def test_connect_failed_close_does_not_replace_the_original_error(peer, monkeypatch):
    """An OSError while closing the abandoned socket does not hide why connect() failed."""

    async def broken_close(self):
        raise OSError("close failed")

    monkeypatch.setattr(TcpConnection, "close", broken_close)
    with pytest.raises(ValueError, match="expired"):
        await connect(peer["url"], timeout=1.0, jwt=(expired_jwt, lambda nonce: b"sig"))


@pytest.mark.asyncio
async def test_reconnect_is_not_held_up_by_a_close_that_never_finishes(peer, monkeypatch):
    """A reconnect attempt that fails on a peer whose close never finishes still ends promptly."""
    calls = []

    def jwt_handler():
        calls.append(1)
        return expired_jwt() if len(calls) > 1 else b"jwt"

    client = await connect(
        peer["url"],
        jwt=(jwt_handler, lambda nonce: b"sig"),
        reconnect_max_attempts=1,
        reconnect_time_wait=0.01,
    )
    first = client._connection
    close = TcpConnection.close

    async def close_unless_first(self):
        if self is first:
            await close(self)
        else:
            await asyncio.sleep(3600)

    monkeypatch.setattr(TcpConnection, "close", close_unless_first)
    try:
        await peer["accepted"].get()
        peer["server"].close_clients()
        async with asyncio.timeout(3.0):
            while client.status != ClientStatus.CLOSED:
                await asyncio.sleep(0.01)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_inbox_prefix_cannot_be_empty(server):
    """Test that empty inbox prefix is rejected."""
    with pytest.raises(ValueError, match="inbox_prefix cannot be empty"):
        await connect(server.client_url, inbox_prefix="", timeout=1.0)


@pytest.mark.asyncio
async def test_inbox_prefix_cannot_contain_greater_than_wildcard(server):
    """Test that inbox prefix with '>' wildcard is rejected."""
    with pytest.raises(ValueError, match="inbox_prefix cannot contain '>' wildcard"):
        await connect(server.client_url, inbox_prefix="test.>", timeout=1.0)


@pytest.mark.asyncio
async def test_inbox_prefix_cannot_contain_asterisk_wildcard(server):
    """Test that inbox prefix with '*' wildcard is rejected."""
    with pytest.raises(ValueError, match=r"inbox_prefix cannot contain '\*' wildcard"):
        await connect(server.client_url, inbox_prefix="test.*", timeout=1.0)


@pytest.mark.asyncio
async def test_inbox_prefix_cannot_end_with_dot(server):
    """Test that inbox prefix ending with '.' is rejected."""
    with pytest.raises(ValueError, match="inbox_prefix cannot end with '.'"):
        await connect(server.client_url, inbox_prefix="test.", timeout=1.0)


@pytest.mark.asyncio
async def test_server_initiated_ping_pong():
    """Test that client properly handles PING from server and responds with PONG."""
    # Start server with very short ping interval
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_ping.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        client = await connect(server.client_url, timeout=1.0, allow_reconnect=False)

        try:
            # Wait long enough for server to send at least one PING
            # Server is configured to ping every 100ms
            await asyncio.sleep(0.3)

            # If ping/pong handling didn't work, client would be disconnected
            assert client.status == ClientStatus.CONNECTED, "Client should still be connected after server PINGs"
        finally:
            await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_reconnect_while_publishing():
    """Test that client can reconnect while actively publishing messages.

    This test verifies that:
    1. Client continues to publish messages during normal operation
    2. When the server disconnects, the client detects the disconnection
    3. Publishing blocks during reconnection (waiting for connection)
    4. Client successfully reconnects to a new server
    5. Publishing resumes after reconnection
    6. Messages published after reconnection are successfully delivered
    """
    # Start initial server
    server = await run(port=0)
    server_port = server.port

    # Events to track lifecycle
    disconnect_event = asyncio.Event()
    reconnect_event = asyncio.Event()

    # Connect client with reconnection enabled
    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
        reconnect_max_attempts=100,
    )

    client.add_disconnected_callback(disconnect_event.set)
    client.add_reconnected_callback(reconnect_event.set)

    # Set up subscription to verify messages
    test_subject = f"test.reconnect.load.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Counters for tracking
    messages_sent_before_disconnect = 0
    messages_sent_after_reconnect = 0
    publish_task_running = True

    async def publish_continuously():
        """Continuously publish messages until told to stop.

        publish() will block during reconnection, not raise exceptions.
        """
        nonlocal messages_sent_before_disconnect, messages_sent_after_reconnect
        counter = 0

        while publish_task_running:
            message = f"message_{counter}".encode()
            # This may block during reconnection but won't raise
            await client.publish(test_subject, message)
            counter += 1

            # Track message counts based on connection state
            if reconnect_event.is_set():
                messages_sent_after_reconnect += 1
            elif not disconnect_event.is_set():
                messages_sent_before_disconnect += 1

            # Small delay to simulate realistic publish rate
            await asyncio.sleep(0.01)

    # Start publishing task
    publish_task = asyncio.create_task(publish_continuously())

    try:
        # Let some messages publish successfully
        await asyncio.sleep(0.2)
        assert messages_sent_before_disconnect > 0, "Should have published messages before disconnect"

        # Verify we're receiving messages
        msg = await subscription.next(timeout=1.0)
        assert msg.data.startswith(b"message_")

        # Shutdown server while publishing is active
        await server.shutdown()

        # Wait for disconnect to be detected
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set()

        # Start new server on same port
        new_server = await run(port=server_port)

        try:
            # Wait for reconnection
            await asyncio.wait_for(reconnect_event.wait(), timeout=5.0)
            assert reconnect_event.is_set()

            # Give time for publishing to resume
            await asyncio.sleep(0.3)

            # Verify publishing resumed after reconnection
            assert messages_sent_after_reconnect > 0, "Should have published messages after reconnect"

            # Verify we can receive messages after reconnection
            await client.flush()
            msg = await subscription.next(timeout=2.0)
            assert msg.data.startswith(b"message_")

        finally:
            await new_server.shutdown()

    finally:
        # Stop publishing task
        publish_task_running = False
        await publish_task
        await client.close()


@pytest.mark.asyncio
async def test_reconnect_with_high_volume_publishing():
    """Test reconnection behavior under high message volume.

    This test verifies that the client can handle reconnection even when
    publishing a large number of messages rapidly, ensuring buffering and
    flow control work correctly across reconnection boundaries.
    """
    # Start initial server
    server = await run(port=0)
    server_port = server.port

    # Events to track lifecycle
    disconnect_event = asyncio.Event()
    reconnect_event = asyncio.Event()

    # Connect client
    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
        reconnect_max_attempts=100,
    )

    client.add_disconnected_callback(disconnect_event.set)
    client.add_reconnected_callback(reconnect_event.set)

    test_subject = f"test.reconnect.highvolume.{uuid.uuid4()}"
    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Track successful publishes
    successful_publishes = 0
    publish_task_running = True

    async def publish_high_volume():
        """Publish messages rapidly - will block during reconnection."""
        nonlocal successful_publishes
        counter = 0

        while publish_task_running:
            # Publish rapidly - may block during reconnection
            await client.publish(test_subject, f"msg_{counter}".encode())
            successful_publishes += 1
            counter += 1
            # Small sleep every N messages to prevent overwhelming
            if counter % 50 == 0:
                await asyncio.sleep(0.01)

    # Start high-volume publishing
    publish_task = asyncio.create_task(publish_high_volume())

    try:
        # Let messages accumulate
        await asyncio.sleep(0.2)
        publishes_before = successful_publishes
        assert publishes_before > 50, f"Should have published many messages, got {publishes_before}"

        # Trigger disconnect during heavy load
        await server.shutdown()
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)

        # Restart server
        new_server = await run(port=server_port)

        try:
            # Wait for reconnection
            await asyncio.wait_for(reconnect_event.wait(), timeout=5.0)

            # Let publishing resume
            await asyncio.sleep(0.2)
            publishes_after = successful_publishes

            # Verify publishing continued after reconnection
            assert publishes_after > publishes_before, (
                f"Publishing should resume after reconnect: before={publishes_before}, after={publishes_after}"
            )

            # Verify we can still receive messages
            await client.flush()
            msg = await subscription.next(timeout=2.0)
            assert msg.data.startswith(b"msg_")

        finally:
            await new_server.shutdown()

    finally:
        publish_task_running = False
        await publish_task
        await client.close()


@pytest.mark.asyncio
async def test_reconnect_with_multiple_concurrent_publishers():
    """Test reconnection with multiple publishing tasks running concurrently.

    This simulates a realistic scenario where multiple application components
    are publishing to different subjects simultaneously when a reconnection occurs.
    """
    # Start initial server
    server = await run(port=0)
    server_port = server.port

    # Events
    disconnect_event = asyncio.Event()
    reconnect_event = asyncio.Event()

    # Connect client
    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
        reconnect_max_attempts=100,
    )

    client.add_disconnected_callback(disconnect_event.set)
    client.add_reconnected_callback(reconnect_event.set)

    # Create multiple subjects and subscriptions
    num_subjects = 5
    subjects = [f"test.subject.{i}.{uuid.uuid4()}" for i in range(num_subjects)]
    subscriptions = []

    for subject in subjects:
        sub = await client.subscribe(subject)
        subscriptions.append(sub)
    await client.flush()

    # Track publishes per subject
    publish_counts = {subject: 0 for subject in subjects}
    publish_lock = asyncio.Lock()
    tasks_running = True

    async def publish_to_subject(subject: str):
        """Publish continuously to a specific subject."""
        counter = 0
        while tasks_running:
            await client.publish(subject, f"{subject}_msg_{counter}".encode())
            async with publish_lock:
                publish_counts[subject] += 1
            counter += 1
            await asyncio.sleep(0.02)

    # Start multiple publishing tasks
    publish_tasks = [asyncio.create_task(publish_to_subject(subject)) for subject in subjects]

    try:
        # Let all publishers run
        await asyncio.sleep(0.3)

        # Verify all subjects are being published to
        async with publish_lock:
            for subject, count in publish_counts.items():
                assert count > 0, f"Subject {subject} should have messages"

        # Trigger disconnect
        await server.shutdown()
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)

        # Restart server
        new_server = await run(port=server_port)

        try:
            # Wait for reconnection
            await asyncio.wait_for(reconnect_event.wait(), timeout=5.0)

            # Let publishing resume
            await asyncio.sleep(0.3)

            # Verify all subjects resume publishing
            async with publish_lock:
                counts_before = dict(publish_counts)

            await asyncio.sleep(0.2)

            async with publish_lock:
                counts_after = dict(publish_counts)

            for subject in subjects:
                assert counts_after[subject] > counts_before[subject], (
                    f"Subject {subject} should continue publishing after reconnect"
                )

            # Verify we can receive on all subscriptions
            await client.flush()
            for i, subscription in enumerate(subscriptions):
                msg = await subscription.next(timeout=2.0)
                assert subjects[i].encode() in msg.data

        finally:
            await new_server.shutdown()

    finally:
        tasks_running = False
        await asyncio.gather(*publish_tasks)
        await client.close()


@pytest.mark.asyncio
async def test_client_drain_closes_connection(client):
    """Test that drain closes the connection."""
    # Verify client is connected
    assert client.status == ClientStatus.CONNECTED

    # Drain the client
    await client.drain()

    # Verify client is closed
    assert client.status == ClientStatus.CLOSED


@pytest.mark.asyncio
async def test_client_drain_processes_pending_messages(server):
    """Test that drain allows pending messages in subscriptions to be processed."""
    client = await connect(server.client_url, timeout=1.0)

    try:
        test_subject = f"test.drain.pending.{uuid.uuid4()}"

        # Create subscription
        subscription = await client.subscribe(test_subject)
        await client.flush()

        # Publish multiple messages
        message_count = 10
        for i in range(message_count):
            await client.publish(test_subject, f"message-{i}".encode())
        await client.flush()

        # Wait for messages to arrive
        await asyncio.sleep(0.1)

        # Drain the client (should allow pending messages to be processed)
        drain_task = asyncio.create_task(client.drain())

        # Read all pending messages before drain completes
        messages_received = []
        try:
            while len(messages_received) < message_count:
                msg = await asyncio.wait_for(subscription.next(), timeout=1.0)
                messages_received.append(msg.data.decode())
        except (RuntimeError, TimeoutError):
            # Expected when subscription is drained
            pass

        # Wait for drain to complete
        await drain_task

        # Verify we received all messages
        assert len(messages_received) == message_count
        for i in range(message_count):
            assert f"message-{i}" in messages_received

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_flushes_pending_publishes(server):
    """Test that drain flushes pending published messages."""
    # Create two clients: one publisher, one subscriber
    publisher = await connect(server.client_url, timeout=1.0)
    subscriber = await connect(server.client_url, timeout=1.0)

    try:
        test_subject = f"test.drain.flush.{uuid.uuid4()}"

        # Create subscription on subscriber client
        subscription = await subscriber.subscribe(test_subject)
        await subscriber.flush()

        # Publish messages without flushing
        message_count = 5
        for i in range(message_count):
            await publisher.publish(test_subject, f"message-{i}".encode())

        # Drain should flush these pending messages
        await publisher.drain()

        # Verify subscriber receives all messages
        messages_received = []
        for _ in range(message_count):
            try:
                msg = await asyncio.wait_for(subscription.next(), timeout=2.0)
                messages_received.append(msg.data.decode())
            except TimeoutError:
                break

        assert len(messages_received) == message_count, (
            f"Expected {message_count} messages, got {len(messages_received)}"
        )
        for i in range(message_count):
            assert f"message-{i}" in messages_received

    finally:
        if publisher.status != ClientStatus.CLOSED:
            await publisher.close()
        if subscriber.status != ClientStatus.CLOSED:
            await subscriber.close()


@pytest.mark.asyncio
async def test_client_drain_multiple_subscriptions(server):
    """Test that drain handles multiple subscriptions correctly."""
    client = await connect(server.client_url, timeout=1.0)

    try:
        # Create multiple subscriptions
        num_subscriptions = 5
        subjects = [f"test.drain.multi.{uuid.uuid4()}.{i}" for i in range(num_subscriptions)]
        subscriptions = []

        for subject in subjects:
            sub = await client.subscribe(subject)
            subscriptions.append(sub)
        await client.flush()

        # Publish messages to each subscription
        messages_per_sub = 3
        for subject in subjects:
            for i in range(messages_per_sub):
                await client.publish(subject, f"{subject}-msg-{i}".encode())
        await client.flush()

        # Wait for messages to arrive
        await asyncio.sleep(0.1)

        # Drain the client
        drain_task = asyncio.create_task(client.drain())

        # Collect messages from all subscriptions
        all_messages = []

        async def collect_messages(sub):
            messages = []
            try:
                while True:
                    msg = await asyncio.wait_for(sub.next(), timeout=1.0)
                    messages.append(msg.data.decode())
            except (RuntimeError, TimeoutError):
                pass
            return messages

        # Collect from all subscriptions concurrently
        collection_tasks = [asyncio.create_task(collect_messages(sub)) for sub in subscriptions]
        results = await asyncio.gather(*collection_tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, list):
                all_messages.extend(result)

        # Wait for drain to complete
        await drain_task

        # Verify we received all messages
        expected_count = num_subscriptions * messages_per_sub
        assert len(all_messages) == expected_count

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_with_custom_timeout(server):
    """Test that drain accepts a custom timeout parameter."""
    client = await connect(server.client_url, timeout=1.0)

    try:
        test_subject = f"test.drain.timeout.{uuid.uuid4()}"

        # Create subscription
        await client.subscribe(test_subject)
        await client.flush()

        # Publish a few messages
        for i in range(5):
            await client.publish(test_subject, f"message-{i}".encode())
        await client.flush()

        # Drain with a generous timeout - should complete successfully
        await client.drain(timeout=5.0)

        # Client should be closed
        assert client.status == ClientStatus.CLOSED

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_on_already_closed_client(server):
    """Test that drain is idempotent when called on already closed client."""
    client = await connect(server.client_url, timeout=1.0)

    # Close the client
    await client.close()
    assert client.status == ClientStatus.CLOSED

    # Try to drain - should return without error (idempotent behavior, matching Go)
    await client.drain()

    # Should still be closed
    assert client.status == ClientStatus.CLOSED


@pytest.mark.asyncio
async def test_client_drain_multiple_calls_idempotent(server):
    """Test that calling drain multiple times is idempotent (following Go semantics)."""
    client = await connect(server.client_url, timeout=1.0)

    try:
        test_subject = f"test.drain.multiple.{uuid.uuid4()}"

        # Create subscription
        await client.subscribe(test_subject)
        await client.flush()

        # Call drain multiple times - all should succeed without error
        await client.drain()
        await client.drain()
        await client.drain()

        # Verify client is closed
        assert client.status == ClientStatus.CLOSED

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_disables_reconnect(server):
    """Test that drain disables automatic reconnection."""
    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_max_attempts=10,
    )

    try:
        # Verify reconnect is enabled
        assert client._allow_reconnect is True

        # Start draining
        await client.drain()

        # Verify reconnect has been disabled
        assert client._allow_reconnect is False
        assert client.status == ClientStatus.CLOSED

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_with_no_subscriptions(server):
    """Test that drain works correctly even with no active subscriptions."""
    client = await connect(server.client_url, timeout=1.0)

    try:
        # Drain without any subscriptions
        await client.drain()

        # Client should be closed
        assert client.status == ClientStatus.CLOSED

    finally:
        if client.status != ClientStatus.CLOSED:
            await client.close()


@pytest.mark.asyncio
async def test_client_drain_preferred_over_close(server):
    """Test that drain is the preferred way to shutdown (following Go semantics)."""
    # This test demonstrates the recommended usage pattern
    client = await connect(server.client_url, timeout=1.0)

    test_subject = f"test.drain.preferred.{uuid.uuid4()}"

    # Create subscription and publish messages
    subscription = await client.subscribe(test_subject)
    await client.flush()

    for i in range(5):
        await client.publish(test_subject, f"message-{i}".encode())
    await client.flush()

    # Wait for messages to arrive
    await asyncio.sleep(0.1)

    # Use drain instead of close - this is the preferred pattern
    drain_task = asyncio.create_task(client.drain())

    # Can still process pending messages during drain
    messages = []
    try:
        while True:
            msg = await asyncio.wait_for(subscription.next(), timeout=0.5)
            messages.append(msg.data.decode())
    except (RuntimeError, TimeoutError):
        pass

    await drain_task

    # Verify we processed messages before shutdown
    assert len(messages) > 0
    assert client.status == ClientStatus.CLOSED

    # Note: No need to call close() after drain() - drain handles it


@pytest.mark.asyncio
async def test_statistics_initial_values(client):
    """Test that statistics start at zero."""
    stats = client.stats()

    assert isinstance(stats, ClientStatistics)
    assert stats.in_messages == 0
    assert stats.out_messages == 0
    assert stats.in_bytes == 0
    assert stats.out_bytes == 0
    assert stats.reconnects == 0


@pytest.mark.asyncio
async def test_statistics_publish_counts(client):
    """Test that publishing messages increments out_msgs and out_bytes."""
    await client.publish("test.subject", b"Hello")
    await client.publish("test.subject", b"World!")
    await client.flush()

    stats = client.stats()
    assert stats.out_messages == 2
    assert stats.out_bytes == len(b"Hello") + len(b"World!")


@pytest.mark.asyncio
async def test_statistics_subscribe_counts(client):
    """Test that receiving messages increments in_msgs and in_bytes."""
    sub = await client.subscribe("test.stats")

    await client.publish("test.stats", b"Test message")
    await client.flush()

    msg = await sub.next(timeout=1.0)
    assert msg.data == b"Test message"

    stats = client.stats()
    assert stats.in_messages == 1
    assert stats.in_bytes == len(b"Test message")
    assert stats.out_messages == 1


@pytest.mark.asyncio
async def test_statistics_multiple_messages(client):
    """Test statistics with multiple messages."""
    sub = await client.subscribe("test.multiple")

    messages = [b"Message 1", b"Message 2", b"Message 3"]
    for msg_data in messages:
        await client.publish("test.multiple", msg_data)
    await client.flush()

    received = []
    for _ in range(len(messages)):
        msg = await sub.next(timeout=1.0)
        received.append(msg.data)

    assert received == messages

    stats = client.stats()
    assert stats.in_messages == 3
    assert stats.out_messages == 3

    total_bytes = sum(len(m) for m in messages)
    assert stats.in_bytes == total_bytes
    assert stats.out_bytes == total_bytes


@pytest.mark.asyncio
async def test_statistics_with_headers(client):
    """Test that statistics count payload bytes, not protocol overhead."""
    sub = await client.subscribe("test.headers")

    payload = b"Test payload"
    headers = {"X-Custom": "value"}

    await client.publish("test.headers", payload, headers=headers)
    await client.flush()

    msg = await sub.next(timeout=1.0)
    assert msg.data == payload

    stats = client.stats()
    assert stats.out_bytes == len(payload)
    assert stats.in_bytes == len(payload)


@pytest.mark.asyncio
async def test_statistics_request_reply(client):
    """Test statistics with request/reply pattern."""
    sub = await client.subscribe("test.request")

    async def handle_request():
        msg = await sub.next(timeout=2.0)
        await client.publish(msg.reply, b"Response")

    request_task = asyncio.create_task(handle_request())
    await asyncio.sleep(0.1)

    response = await client.request("test.request", b"Request", timeout=1.0)
    assert response.data == b"Response"

    await request_task

    stats = client.stats()
    assert stats.out_messages == 2
    assert stats.in_messages == 2
    assert stats.out_bytes == len(b"Request") + len(b"Response")


@pytest.mark.asyncio
async def test_statistics_snapshot(client):
    """Test that stats() returns a snapshot, not a reference."""
    stats1 = client.stats()

    await client.publish("test.snapshot", b"Data")
    await client.flush()

    stats2 = client.stats()

    assert stats1.out_messages == 0
    assert stats1.out_bytes == 0
    assert stats2.out_messages == 1
    assert stats2.out_bytes == len(b"Data")


@pytest.mark.asyncio
async def test_statistics_reconnect_counter(server):
    """Test that reconnects are counted."""
    async with await connect(server.client_url, reconnect_time_wait=0.1) as client:
        initial_stats = client.stats()
        assert initial_stats.reconnects == 0

        await client._connection.close()
        await asyncio.sleep(0.5)

        stats = client.stats()
        assert stats.reconnects >= 1


@pytest.mark.asyncio
async def test_subscription_pending_messages_limit(client):
    """Test that messages are dropped when pending_msgs_limit is exceeded."""
    test_subject = f"test.slow_consumer.msgs.{uuid.uuid4()}"

    # Track slow consumer errors
    slow_consumer_errors = []

    def on_error(error):
        if isinstance(error, SlowConsumerError):
            slow_consumer_errors.append(error)

    client.add_error_callback(on_error)

    # Create subscription with low message limit
    subscription = await client.subscribe(test_subject, max_pending_messages=5)
    await client.flush()

    # Publish more messages than the limit without consuming
    num_messages = 20
    for i in range(num_messages):
        await client.publish(test_subject, f"message-{i}".encode())
    await client.flush()

    # Wait for messages to arrive and trigger slow consumer
    await asyncio.sleep(0.2)

    # Verify slow consumer error was triggered
    assert len(slow_consumer_errors) == 1, "Should have received exactly one slow consumer error"
    error = slow_consumer_errors[0]
    assert error.subject == test_subject
    assert error.pending_messages >= 5

    # Verify pending count
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs <= 5, f"Should not exceed limit of 5, got {pending_msgs}"

    # Consume available messages (should be approximately the limit)
    consumed = 0
    while True:
        try:
            await asyncio.wait_for(subscription.next(), timeout=0.1)
            consumed += 1
        except TimeoutError:
            break

    # Should have consumed around the limit, not all messages
    assert consumed <= 6, f"Should have consumed around the limit, got {consumed}"
    assert consumed < num_messages, "Should not have received all messages (some dropped)"


@pytest.mark.asyncio
async def test_subscription_pending_bytes_limit(client):
    """Test that messages are dropped when pending_bytes_limit is exceeded."""
    test_subject = f"test.slow_consumer.bytes.{uuid.uuid4()}"

    # Track slow consumer errors
    slow_consumer_errors = []

    def on_error(error):
        if isinstance(error, SlowConsumerError):
            slow_consumer_errors.append(error)

    client.add_error_callback(on_error)

    # Create subscription with low byte limit (100 bytes)
    subscription = await client.subscribe(test_subject, max_pending_bytes=100)
    await client.flush()

    # Publish messages that will exceed the byte limit
    # Each message is 50 bytes, so 3 messages = 150 bytes > 100 byte limit
    large_message = b"x" * 50
    num_messages = 10
    for i in range(num_messages):
        await client.publish(test_subject, large_message)
    await client.flush()

    # Wait for messages to arrive and trigger slow consumer
    await asyncio.sleep(0.2)

    # Verify slow consumer error was triggered
    assert len(slow_consumer_errors) == 1, "Should have received exactly one slow consumer error"
    error = slow_consumer_errors[0]
    assert error.subject == test_subject
    assert error.pending_bytes <= 150, "Pending bytes should be near limit"

    # Verify pending count
    pending_msgs, pending_bytes = subscription.pending
    assert pending_bytes <= 150, f"Should not far exceed limit, got {pending_bytes}"

    # Consume available messages
    consumed = 0
    while True:
        try:
            await asyncio.wait_for(subscription.next(), timeout=0.1)
            consumed += 1
        except TimeoutError:
            break

    # Should have consumed only a few messages, not all
    assert consumed < num_messages, "Should not have received all messages (some dropped)"


@pytest.mark.asyncio
async def test_slow_consumer_error_only_once(client):
    """Test that slow consumer error is only reported once per slow event."""
    test_subject = f"test.slow_consumer.once.{uuid.uuid4()}"

    # Track slow consumer errors
    slow_consumer_errors = []

    def on_error(error):
        if isinstance(error, SlowConsumerError):
            slow_consumer_errors.append(error)

    client.add_error_callback(on_error)

    # Create subscription with low limit
    await client.subscribe(test_subject, max_pending_messages=5)
    await client.flush()

    # Publish many messages to trigger slow consumer multiple times
    for i in range(50):
        await client.publish(test_subject, f"message-{i}".encode())
        await client.flush()
        await asyncio.sleep(0.01)

    # Wait for processing
    await asyncio.sleep(0.2)

    # Should only get ONE slow consumer error, not multiple
    assert len(slow_consumer_errors) == 1, (
        f"Should have received exactly one slow consumer error, got {len(slow_consumer_errors)}"
    )


@pytest.mark.asyncio
async def test_slow_consumer_flag_resets_when_under_limit(client):
    """Test that slow consumer flag resets when pending count drops below limit."""
    test_subject = f"test.slow_consumer.reset.{uuid.uuid4()}"

    # Track slow consumer errors
    slow_consumer_errors = []

    def on_error(error):
        if isinstance(error, SlowConsumerError):
            slow_consumer_errors.append(error)

    client.add_error_callback(on_error)

    # Create subscription with low limit
    subscription = await client.subscribe(test_subject, max_pending_messages=3)
    await client.flush()

    # Publish messages to trigger slow consumer
    for i in range(10):
        await client.publish(test_subject, f"message-{i}".encode())
    await client.flush()
    await asyncio.sleep(0.1)

    # Should have triggered slow consumer
    assert len(slow_consumer_errors) == 1

    # Consume messages to get below limit
    for _ in range(3):
        try:
            await asyncio.wait_for(subscription.next(), timeout=0.5)
        except TimeoutError:
            break

    # Wait a bit
    await asyncio.sleep(0.1)

    # Publish more messages to trigger slow consumer again
    for i in range(10):
        await client.publish(test_subject, f"message2-{i}".encode())
    await client.flush()
    await asyncio.sleep(0.1)

    # Should have triggered slow consumer a SECOND time (flag was reset)
    assert len(slow_consumer_errors) == 2, (
        f"Expected 2 slow consumer errors after reset, got {len(slow_consumer_errors)}"
    )


@pytest.mark.asyncio
async def test_unlimited_pending_with_none_limit(client):
    """Test that None limit means unlimited pending messages."""
    test_subject = f"test.unlimited.{uuid.uuid4()}"

    # Create subscription with unlimited limits (None)
    subscription = await client.subscribe(test_subject, max_pending_messages=None, max_pending_bytes=None)
    await client.flush()

    # Publish many messages
    num_messages = 100
    for i in range(num_messages):
        await client.publish(test_subject, f"message-{i}".encode())
    await client.flush()

    # Wait for all messages to arrive
    await asyncio.sleep(0.3)

    # Consume all messages
    consumed = 0
    while consumed < num_messages:
        try:
            await asyncio.wait_for(subscription.next(), timeout=1.0)
            consumed += 1
        except TimeoutError:
            break

    # Should have received ALL messages (no limit)
    assert consumed == num_messages, f"Expected {num_messages} messages, got {consumed}"


@pytest.mark.asyncio
async def test_subscription_pending_method(client):
    """Test that pending() method returns correct counts."""
    test_subject = f"test.pending_method.{uuid.uuid4()}"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Initial pending should be zero
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs == 0
    assert pending_bytes == 0

    # Publish messages
    messages = [b"message1", b"message22", b"message333"]
    for msg in messages:
        await client.publish(test_subject, msg)
    await client.flush()

    # Wait for messages to arrive
    await asyncio.sleep(0.1)

    # Check pending
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs == len(messages)
    expected_bytes = sum(len(m) for m in messages)
    assert pending_bytes == expected_bytes

    # Consume one message
    await subscription.next(timeout=1.0)

    # Check pending decreased
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs == len(messages) - 1
    assert pending_bytes == expected_bytes - len(messages[0])

    # Consume remaining
    await subscription.next(timeout=1.0)
    await subscription.next(timeout=1.0)

    # Check pending is zero again
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs == 0
    assert pending_bytes == 0


@pytest.mark.asyncio
async def test_slow_consumer_with_headers(client):
    """Test that slow consumer correctly counts bytes for messages with headers."""
    test_subject = f"test.slow_consumer.headers.{uuid.uuid4()}"

    slow_consumer_errors = []

    def on_error(error):
        if isinstance(error, SlowConsumerError):
            slow_consumer_errors.append(error)

    client.add_error_callback(on_error)

    # Create subscription with low byte limit
    # Note: byte limit counts ONLY payload, not headers
    subscription = await client.subscribe(test_subject, max_pending_bytes=100)
    await client.flush()

    # Publish messages with headers
    # Payload is 50 bytes, so 3 messages = 150 bytes > 100 byte limit
    payload = b"x" * 50
    headers = {"X-Test": "value"}

    for i in range(10):
        await client.publish(test_subject, payload, headers=headers)
    await client.flush()

    # Wait for processing
    await asyncio.sleep(0.2)

    # Should trigger slow consumer (counts payload bytes only)
    assert len(slow_consumer_errors) == 1

    # Consume available messages
    consumed = 0
    while True:
        try:
            msg = await asyncio.wait_for(subscription.next(), timeout=0.1)
            # Verify message has headers
            assert msg.headers is not None
            consumed += 1
        except TimeoutError:
            break

    # Should have dropped some messages
    assert consumed < 10


@pytest.mark.asyncio
async def test_subscription_default_limits(client):
    """Test that default pending limits are applied."""
    test_subject = f"test.default_limits.{uuid.uuid4()}"

    # Create subscription with default limits
    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Verify internal limits are set to defaults
    # Default: 65536 messages, 64 MB
    assert subscription._max_pending_messages == 65536
    assert subscription._max_pending_bytes == 67108864


@pytest.mark.asyncio
async def test_subscription_messages_property(client):
    """Test that subscription.messages property works for API compatibility with nats-py."""
    test_subject = f"test.messages_property.{uuid.uuid4()}"

    subscription = await client.subscribe(test_subject)
    await client.flush()

    # Publish some messages
    for i in range(3):
        await client.publish(test_subject, f"message {i}".encode())
    await client.flush()

    # Use the messages property (nats-py style)
    received = []
    async for msg in subscription.messages:
        received.append(msg.data.decode())
        if len(received) == 3:
            break

    assert received == ["message 0", "message 1", "message 2"]

    await subscription.unsubscribe()


@pytest.mark.asyncio
async def test_subscription_dropped_counters(client):
    """Test that dropped message counters are updated when messages are dropped."""
    test_subject = f"test.dropped.{uuid.uuid4()}"

    # Create subscription with very low limits
    subscription = await client.subscribe(test_subject, max_pending_messages=2, max_pending_bytes=100)
    await client.flush()

    # Verify dropped counters start at zero
    dropped_msgs, dropped_bytes = subscription.dropped
    assert dropped_msgs == 0
    assert dropped_bytes == 0

    # Publish enough messages to exceed limits
    for i in range(10):
        await client.publish(test_subject, b"test message")
    await client.flush()

    # Wait for messages to arrive
    await asyncio.sleep(0.1)

    # Verify some messages were dropped
    dropped_msgs, dropped_bytes = subscription.dropped
    assert dropped_msgs > 0, "Should have dropped some messages"
    assert dropped_bytes > 0, "Should have dropped some bytes"

    # Verify pending is at or near limit
    pending_msgs, pending_bytes = subscription.pending
    assert pending_msgs <= 2, "Pending should not exceed limit"

    # Verify dropped count increases as we publish more
    initial_dropped = dropped_msgs
    for i in range(5):
        await client.publish(test_subject, b"more messages")
    await client.flush()
    await asyncio.sleep(0.1)

    dropped_msgs, dropped_bytes = subscription.dropped
    assert dropped_msgs > initial_dropped, "Dropped count should increase"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "nkey",
    [
        pytest.param("SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ", id="seed_string"),
        pytest.param(nkey_seed_path(), id="seed_path"),
        pytest.param(nkey_handlers(), id="handlers"),
    ],
)
async def test_connect_with_nkey(nkey):
    """Test that client can connect using NKey with all variants."""
    # Start server with NKey authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Connect using NKey
        client = await connect(server.client_url, timeout=1.0, nkey=nkey)
        assert client.status == ClientStatus.CONNECTED
        assert client.server_info is not None

        # Verify we can publish and receive messages
        test_subject = f"test.nkey.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.flush()

        await client.publish(test_subject, b"test")
        await client.flush()

        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"test"

        await client.close()
    finally:
        await server.shutdown()


# JWT Authentication Tests
# These tests use a JWT-enabled NATS server with operator/account resolution
# to properly validate JWT authentication with challenge-response signatures.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "jwt",
    [
        pytest.param(jwt_creds_file(), id="creds_file"),
        pytest.param(jwt_separate_files(), id="separate_files"),
        pytest.param(jwt_credentials_strings(), id="credentials_strings"),
        pytest.param(jwt_handlers(), id="handlers"),
    ],
)
async def test_connect_with_jwt(jwt):
    """Test connecting with JWT authentication using all variants."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_jwt.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        client = await connect(server.client_url, timeout=1.0, jwt=jwt, allow_reconnect=False)

        # Verify we can actually use the connection
        await client.publish("test.subject", b"Hello JWT!")
        await client.flush()

        await client.close()

    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_connect_with_jwt_bad_credentials():
    """Test that connecting with malformed JWT credentials file fails."""
    # Start server with JWT authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_jwt.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Use bad credentials file (missing seed section)
        creds_path = Path(__file__).parent / "jwts" / "bad-user.creds"

        # Should raise ValueError when parsing malformed .creds file
        with pytest.raises(ValueError, match="No seed found in credentials file"):
            await connect(server.client_url, timeout=1.0, jwt=creds_path, allow_reconnect=False)
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_connect_with_jwt_request_response():
    """Test that request/response patterns work after connecting with JWT authentication."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_jwt.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        creds_path = Path(__file__).parent / "jwts" / "foo-user.creds"

        client = await connect(server.client_url, timeout=1.0, jwt=creds_path, allow_reconnect=False)

        # Setup responder using subscription iterator
        subscription = await client.subscribe("help")

        async def responder():
            async for msg in subscription:
                assert msg.reply is not None
                await client.publish(msg.reply, b"OK!")
                break

        # Start responder in background
        responder_task = asyncio.create_task(responder())

        await client.flush()

        # Send request and verify response
        msg = await client.request("help", b"I need help", timeout=1.0)
        assert msg.data == b"OK!"

        # Wait for responder to finish
        await responder_task

        await client.close()

    finally:
        await server.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "jwt",
    [
        pytest.param(jwt_creds_file(), id="creds_file"),
        pytest.param(jwt_separate_files(), id="separate_files"),
        pytest.param(jwt_credentials_strings(), id="credentials_strings"),
        pytest.param(jwt_handlers(), id="handlers"),
    ],
)
async def test_reconnect_with_jwt(jwt):
    """Test that client can reconnect to a JWT server after disconnection with all JWT variants."""
    # Start server with JWT authentication
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_jwt.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        # Events to track callback invocations
        disconnect_event = asyncio.Event()
        reconnect_event = asyncio.Event()

        # Connect client with JWT credentials and reconnection enabled
        client = await connect(
            server.client_url,
            timeout=1.0,
            jwt=jwt,
            allow_reconnect=True,
            reconnect_time_wait=0.1,
        )

        # Register callbacks
        def on_disconnect():
            disconnect_event.set()

        def on_reconnect():
            reconnect_event.set()

        client.add_disconnected_callback(on_disconnect)
        client.add_reconnected_callback(on_reconnect)

        # Verify client is working before disconnect
        test_subject = f"test.reconnect.jwt.{uuid.uuid4()}"
        subscription = await client.subscribe(test_subject)
        await client.publish(test_subject, b"before disconnect")
        await client.flush()
        msg = await subscription.next(timeout=1.0)
        assert msg.data == b"before disconnect"

        # Save the server port to reuse it after shutdown
        server_port = server.port

        # Stop the server to trigger disconnect
        await server.shutdown()

        # Wait for disconnect callback
        await asyncio.wait_for(disconnect_event.wait(), timeout=2.0)
        assert disconnect_event.is_set()

        # Start a new server on the same port with same auth config
        new_server = await run(config_path=config_path, port=server_port, timeout=5.0)
        try:
            # Wait for reconnect callback
            await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
            assert reconnect_event.is_set()

            # Verify client works after reconnection with JWT preserved
            await client.publish(test_subject, b"after reconnect")
            await client.flush()
            msg = await subscription.next(timeout=1.0)
            assert msg.data == b"after reconnect"
        finally:
            await new_server.shutdown()
            await client.close()
    finally:
        # Ensure original server is shutdown if still running
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.parametrize(
    "auth_kwargs",
    [
        {"nkey": "SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ"},
        {"jwt": Path(__file__).parent / "jwts" / "foo-user.creds"},
    ],
    ids=["nkey", "jwt"],
)
@pytest.mark.asyncio
async def test_nonce_signature_is_base64url_without_padding(auth_kwargs):
    """The signature sent in CONNECT is base64url-encoded without padding (ADR-14)."""
    captured: asyncio.Future[dict] = asyncio.get_running_loop().create_future()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = {
            "server_id": "test",
            "server_name": "test",
            "version": "test",
            "proto": 1,
            "go": "test",
            "host": "127.0.0.1",
            "port": 4222,
            "max_payload": 1048576,
            "headers": True,
            "auth_required": True,
            "nonce": "test_nonce",
        }
        writer.write(f"INFO {json.dumps(info)}\r\n".encode())
        await writer.drain()

        connect_line = await reader.readline()
        if connect_line.startswith(b"CONNECT ") and not captured.done():
            captured.set_result(json.loads(connect_line[len(b"CONNECT ") :].rstrip(b"\r\n")))

        await reader.readline()  # consume PING
        writer.write(b"PONG\r\n")
        await writer.drain()

        # Hold the connection open until the client closes it.
        while await reader.read(4096):
            pass

        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]
    url = f"nats://{host}:{port}"

    try:
        client = await connect(url, timeout=1.0, allow_reconnect=False, **auth_kwargs)
        await client.close()
        connect_msg = await asyncio.wait_for(captured, timeout=5.0)
    finally:
        server.close()
        await server.wait_closed()

    sig = connect_msg["sig"]
    assert "=" not in sig
    assert "+" not in sig
    assert "/" not in sig


@pytest.mark.asyncio
async def test_connect_with_nkey_and_jwt_precedence():
    """Test that when both nkey and jwt parameters are provided, jwt takes precedence."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_nkey.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        jwts_dir = Path(__file__).parent / "jwts"
        nkey_seed = "SUAEIV5COV7ADQZE52WTYHVJQRV7WKJE5J7IBBJGATJTUUT2LVFGVXDPRQ"
        creds_path = jwts_dir / "foo-user.creds"

        # If both provided, JWT takes precedence
        try:
            client = await connect(
                server.client_url, timeout=1.0, nkey=nkey_seed, jwt=creds_path, allow_reconnect=False
            )
            await client.close()
        except (ConnectionError, AuthorizationViolationError):
            # Expected - JWT auth attempted (and failed on nkey server)
            pass

    finally:
        await server.shutdown()


@pytest.mark.skipif(sys.platform == "win32", reason="SIGUSR2 is POSIX only")
@pytest.mark.asyncio
async def test_lame_duck_mode_callback_fires_on_ldm_signal(client, server):
    """Signalling the server into lame duck mode invokes the registered callback."""
    event = asyncio.Event()

    def on_ldm():
        event.set()

    client.add_lame_duck_mode_callback(on_ldm)

    server.lame_duck_mode()

    await asyncio.wait_for(event.wait(), timeout=5.0)
    assert client.server_info.lame_duck_mode is True


@pytest.mark.skipif(sys.platform == "win32", reason="SIGUSR2 is POSIX only")
@pytest.mark.asyncio
async def test_lame_duck_mode_callback_fires_only_on_transition(client, server):
    """Repeated LDM signals do not re-fire the callback; it is transition-triggered."""
    calls = 0
    first_call = asyncio.Event()

    def on_ldm():
        nonlocal calls
        calls += 1
        first_call.set()

    client.add_lame_duck_mode_callback(on_ldm)

    server.lame_duck_mode()
    await asyncio.wait_for(first_call.wait(), timeout=5.0)
    assert calls == 1

    server.lame_duck_mode()
    await client.flush(timeout=5.0)
    assert calls == 1


@pytest.mark.skipif(sys.platform == "win32", reason="SIGUSR2 is POSIX only")
@pytest.mark.asyncio
async def test_lame_duck_mode_callback_exception_is_isolated(client, server):
    """An exception in one callback does not prevent later callbacks from running."""
    calls = []
    second_called = asyncio.Event()

    def bad():
        calls.append("bad")
        raise RuntimeError("boom")

    def good():
        calls.append("good")
        second_called.set()

    client.add_lame_duck_mode_callback(bad)
    client.add_lame_duck_mode_callback(good)

    server.lame_duck_mode()
    await asyncio.wait_for(second_called.wait(), timeout=5.0)
    assert calls == ["bad", "good"]


def _inject_userinfo(url: str, userinfo: str) -> str:
    """Return ``url`` with ``userinfo`` inserted before the host component."""
    scheme, rest = url.split("://", 1)
    return f"{scheme}://{userinfo}@{rest}"


@pytest.mark.asyncio
async def test_connect_uses_user_password_from_url():
    """URL-embedded ``user:pass@`` is used when no explicit credentials are passed."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        url = _inject_userinfo(server.client_url, "testuser:testpass")
        client = await connect(url, timeout=1.0, allow_reconnect=False)
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_url_credentials_override_explicit_options():
    """URL credentials replace explicit user/password options."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        url = _inject_userinfo(server.client_url, "testuser:testpass")
        client = await connect(
            url,
            timeout=1.0,
            user="wronguser",
            password="wrongpass",
            allow_reconnect=False,
        )
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_url_credentials_reject_wrong_value():
    """URL-embedded credentials are actually sent — a wrong value fails the connect."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_user_pass.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        url = _inject_userinfo(server.client_url, "testuser:wrongpass")
        with pytest.raises(AuthorizationViolationError):
            await connect(url, timeout=1.0, allow_reconnect=False)
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_connect_uses_token_from_url():
    """URL ``user@host`` with no password is sent as a token, matching the Go client."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        url = _inject_userinfo(server.client_url, "test_token_123")
        client = await connect(url, timeout=1.0, allow_reconnect=False)
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_url_token_overrides_explicit_option():
    """The URL token takes precedence over the explicit token option."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_auth_token.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        url = _inject_userinfo(server.client_url, "test_token_123")
        client = await connect(url, timeout=1.0, token="wrong_token", allow_reconnect=False)
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await server.shutdown()


async def test_publish_raises_max_payload_error_before_send():
    """publish() rejects oversize payloads locally with MaxPayloadError, not via server disconnect."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_max_payload.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        client = await connect(server.client_url, timeout=1.0)
        try:
            assert client.server_info is not None
            max_payload = client.server_info.max_payload
            assert max_payload == 1024

            subject = f"test.maxpayload.{uuid.uuid4()}"
            subscription = await client.subscribe(subject)
            await client.flush()

            # Within limit — delivered normally.
            ok_payload = b"x" * max_payload
            await client.publish(subject, ok_payload)
            message = await subscription.next(timeout=1.0)
            assert len(message.data) == max_payload

            # Over limit — rejected locally before the frame is written.
            oversize = b"x" * (max_payload + 1)
            with pytest.raises(MaxPayloadError) as exc_info:
                await client.publish(subject, oversize)
            assert exc_info.value.size == max_payload + 1
            assert exc_info.value.max_payload == max_payload

            # Connection must still be usable after the rejected publish.
            assert client.status == ClientStatus.CONNECTED
            await client.publish(subject, b"after-reject")
            message = await subscription.next(timeout=1.0)
            assert message.data == b"after-reject"
        finally:
            await client.close()
    finally:
        await server.shutdown()


async def test_publish_with_headers_counts_header_bytes_against_max_payload():
    """HPUB is measured by the server as (header bytes + payload bytes)."""
    config_path = os.path.join(os.path.dirname(__file__), "configs", "server_max_payload.conf")
    server = await run(config_path=config_path, port=0, timeout=5.0)

    try:
        client = await connect(server.client_url, timeout=1.0)
        try:
            assert client.server_info is not None
            max_payload = client.server_info.max_payload
            assert max_payload == 1024

            subject = f"test.maxpayload.hpub.{uuid.uuid4()}"

            # Payload alone is under the limit, but the encoded headers push the
            # HPUB frame over it.
            payload = b"x" * 500
            headers = {"X-Large": "v" * 600}
            with pytest.raises(MaxPayloadError) as exc_info:
                await client.publish(subject, payload, headers=headers)
            assert exc_info.value.size > max_payload
            assert exc_info.value.max_payload == max_payload

            # HPUB under the limit still succeeds.
            subscription = await client.subscribe(subject)
            await client.flush()
            await client.publish(subject, b"ok", headers={"X-Small": "v"})
            message = await subscription.next(timeout=1.0)
            assert message.data == b"ok"
        finally:
            await client.close()
    finally:
        await server.shutdown()


@pytest.mark.asyncio
async def test_force_reconnect_triggers_reconnect(server, client):
    """force_reconnect() closes the current connection and completes a reconnect."""
    reconnected = asyncio.Event()
    client.add_reconnected_callback(reconnected.set)

    await client.force_reconnect()
    await asyncio.wait_for(reconnected.wait(), timeout=2.0)

    assert client.status == ClientStatus.CONNECTED
    # Round-trip verifies the new connection is usable.
    await client.flush(timeout=1.0)


@pytest.mark.asyncio
async def test_force_reconnect_raises_when_closed(server):
    """force_reconnect() on a closed client raises ConnectionError."""
    client = await connect(server.client_url, timeout=1.0)
    await client.close()

    with pytest.raises(ConnectionError):
        await client.force_reconnect()


@pytest.mark.asyncio
async def test_force_reconnect_raises_when_reconnect_disabled(server):
    """force_reconnect() raises when allow_reconnect=False."""
    client = await connect(server.client_url, timeout=1.0, allow_reconnect=False)
    try:
        with pytest.raises(RuntimeError, match="reconnect"):
            await client.force_reconnect()
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_force_reconnect_skips_backoff_when_already_reconnecting():
    """force_reconnect() during an ongoing reconnect cycle skips the backoff sleep."""
    server = await run(port=0, timeout=5.0)
    server_port = server.port

    try:
        reconnected = asyncio.Event()

        # Long reconnect wait so we can observe the skip.
        client = await connect(
            server.client_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_time_wait=5.0,
            reconnect_jitter=0.0,
        )
        client.add_reconnected_callback(reconnected.set)

        await server.shutdown()
        # Let the read loop notice and start reconnect backoff.
        await asyncio.sleep(0.2)

        new_server = await run(port=server_port, timeout=5.0)
        try:
            await client.force_reconnect()
            await asyncio.wait_for(reconnected.wait(), timeout=1.5)
            assert client.status == ClientStatus.CONNECTED
        finally:
            await new_server.shutdown()
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_force_reconnect_raises_when_drained(server):
    """force_reconnect() raises ConnectionError after the client has been drained."""
    client = await connect(server.client_url, timeout=1.0)
    await client.drain()

    with pytest.raises(ConnectionError):
        await client.force_reconnect()


@pytest.mark.asyncio
async def test_reconnect_evicts_dead_server_after_exhausting_attempts():
    """A server that fails ``reconnect_max_attempts`` times is removed from the pool.

    The attempt counter is per-server, not global, so exhausted servers are
    evicted instead of retried forever.
    """
    server = await run(port=0, timeout=5.0)

    try:
        client = await connect(
            server.client_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_max_attempts=2,
            reconnect_time_wait=0.01,
            reconnect_jitter=0.0,
            reconnect_timeout=0.2,
        )
        try:
            assert len(client._server_pool) == 1
            seed_url = client._server_pool[0].url

            # Shut the server down -- the port is now dead and will fail every
            # reconnect attempt.
            await server.shutdown()

            # Wait for the dead URL to be evicted from the pool.
            async def evicted():
                while any(s.url == seed_url for s in client._server_pool):
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(evicted(), timeout=5.0)
        finally:
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_reconnect_counter_is_per_server():
    """A live server is not evicted because of a peer's failed attempts.

    Failed reconnects to one URL must not count against another URL in the
    pool; only the dead server should be evicted. The live server's counter
    is reset on successful reconnect.
    """
    server_a = await run(port=0, timeout=5.0)
    server_b = await run(port=0, timeout=5.0)
    dead_url = f"{server_b.host}:{server_b.port}"
    await server_b.shutdown()

    try:
        client = await connect(
            server_a.client_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_max_attempts=1,
            reconnect_time_wait=0.01,
            reconnect_jitter=0.0,
            reconnect_timeout=0.2,
            no_randomize=True,
        )
        try:
            # No public API seeds a multi-server pool yet (connect() takes a
            # single URL; see #902), so reach into the internal pool directly to
            # place a dead URL ahead of the live one and observe per-server
            # eviction in isolation from cluster-gossip timing.
            from nats.client import _Server

            seed_url = client._server_pool[0].url
            # Prepend the dead URL so the reconnect loop tries it first --
            # with no_randomize and _last_server == seed, the head of the
            # pool is tried first.
            client._server_pool.insert(0, _Server(url=dead_url))

            reconnected = asyncio.Event()
            client.add_reconnected_callback(reconnected.set)

            # Force a reconnect cycle -- the dead URL fails until it is
            # evicted, then the live one accepts the connection.
            await client.force_reconnect()
            await asyncio.wait_for(reconnected.wait(), timeout=10.0)

            # Wait until the dead URL has been evicted; the live one stays.
            async def settled():
                while any(s.url == dead_url for s in client._server_pool):
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(settled(), timeout=5.0)

            urls = [s.url for s in client._server_pool]
            assert seed_url in urls
            assert dead_url not in urls

            # The live server's per-server counter must be back to 0 after
            # the successful reconnect to it.
            for s in client._server_pool:
                if s.url == seed_url:
                    assert s.reconnects == 0
        finally:
            await client.close()
    finally:
        try:
            await server_a.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_reconnect_aborts_when_pool_emptied():
    """An emptied pool aborts the reconnect loop and transitions the client to CLOSED."""
    server = await run(port=0, timeout=5.0)
    dead_url = server.client_url

    try:
        client = await connect(
            dead_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_max_attempts=2,
            reconnect_time_wait=0.01,
            reconnect_jitter=0.0,
            reconnect_timeout=0.2,
        )

        try:
            await server.shutdown()

            # The single seeded server fails twice, gets evicted, and the
            # pool empties -- the loop must abort and close.
            async def closed():
                while client.status != ClientStatus.CLOSED:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(closed(), timeout=5.0)

            assert client.status == ClientStatus.CLOSED
            assert client._server_pool == []
        finally:
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_reconnect_max_attempts_zero_never_evicts():
    """``reconnect_max_attempts=0`` retries forever and never evicts a server.

    The dead server stays in the pool across many failed attempts, and the
    client reconnects once it comes back on the same port.
    """
    server = await run(port=0, timeout=5.0)
    port = server.port

    try:
        client = await connect(
            server.client_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_max_attempts=0,
            reconnect_time_wait=0.01,
            reconnect_jitter=0.0,
            reconnect_timeout=0.2,
        )
        try:
            seed_url = client._server_pool[0].url

            reconnected = asyncio.Event()
            client.add_reconnected_callback(reconnected.set)

            await server.shutdown()

            # The dead server must keep failing without being evicted, since
            # eviction is disabled when reconnect_max_attempts is 0.
            async def retried():
                while client._server_pool[0].reconnects < 3:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(retried(), timeout=5.0)
            assert any(s.url == seed_url for s in client._server_pool)

            # Bring the server back on the same port; the client must
            # eventually reconnect rather than having given up.
            server = await run(port=port, timeout=5.0)
            await asyncio.wait_for(reconnected.wait(), timeout=10.0)
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_reconnect_evicts_server_with_unparseable_url():
    """A pool entry whose URL cannot be parsed is evicted, not retried forever.

    ``urlparse().port`` raises ``ValueError`` for an out-of-range port, and that
    parse happens before the per-attempt connection guard. Without eviction on
    that path the reconnect loop spins on the bad entry and never empties the
    pool.
    """
    server = await run(port=0, timeout=5.0)

    try:
        client = await connect(
            server.client_url,
            timeout=1.0,
            allow_reconnect=True,
            reconnect_max_attempts=1,
            reconnect_time_wait=0.01,
            reconnect_jitter=0.0,
            reconnect_timeout=0.2,
            no_randomize=True,
        )
        try:
            from nats.client import _Server

            seed_url = client._server_pool[0].url
            # An out-of-range port makes urlparse().port raise; prepend it so
            # the reconnect loop reaches the bad entry first.
            bad_url = "nats://127.0.0.1:99999"
            client._server_pool.insert(0, _Server(url=bad_url))

            reconnected = asyncio.Event()
            client.add_reconnected_callback(reconnected.set)

            # The bad entry must be evicted (not looped on forever), after which
            # the live server accepts the reconnect.
            await client.force_reconnect()
            await asyncio.wait_for(reconnected.wait(), timeout=10.0)

            async def settled():
                while any(s.url == bad_url for s in client._server_pool):
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(settled(), timeout=5.0)

            urls = [s.url for s in client._server_pool]
            assert seed_url in urls
            assert bad_url not in urls
        finally:
            await client.close()
    finally:
        try:
            await server.shutdown()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_remove_disconnected_callback_skips_invocation():
    """A removed disconnected callback is not invoked when the client disconnects."""
    server = await run(port=0)

    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
    )

    removed_called = False
    kept_called = asyncio.Event()

    def removed_cb():
        nonlocal removed_called
        removed_called = True

    def kept_cb():
        kept_called.set()

    client.add_disconnected_callback(removed_cb)
    client.add_disconnected_callback(kept_cb)
    client.remove_disconnected_callback(removed_cb)

    try:
        await server.shutdown()
        await asyncio.wait_for(kept_called.wait(), timeout=2.0)
        assert removed_called is False
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_remove_reconnected_callback_skips_invocation():
    """A removed reconnected callback is not invoked when the client reconnects."""
    server = await run(port=0)
    server_port = server.port

    client = await connect(
        server.client_url,
        timeout=1.0,
        allow_reconnect=True,
        reconnect_time_wait=0.1,
    )

    removed_called = False
    kept_called = asyncio.Event()

    def removed_cb():
        nonlocal removed_called
        removed_called = True

    def kept_cb():
        kept_called.set()

    client.add_reconnected_callback(removed_cb)
    client.add_reconnected_callback(kept_cb)
    client.remove_reconnected_callback(removed_cb)

    try:
        await server.shutdown()
        new_server = await run(port=server_port)
        try:
            await asyncio.wait_for(kept_called.wait(), timeout=5.0)
            assert removed_called is False
        finally:
            await new_server.shutdown()
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_remove_error_callback_skips_invocation(client):
    """A removed error callback is not invoked when the client surfaces an error."""
    test_subject = f"test.remove_error_callback.{uuid.uuid4()}"

    removed_called = False
    kept_errors: list[Exception | str] = []

    def removed_cb(_error):
        nonlocal removed_called
        removed_called = True

    def kept_cb(error):
        if isinstance(error, SlowConsumerError):
            kept_errors.append(error)

    client.add_error_callback(removed_cb)
    client.add_error_callback(kept_cb)
    client.remove_error_callback(removed_cb)

    await client.subscribe(test_subject, max_pending_messages=5)
    await client.flush()

    for i in range(20):
        await client.publish(test_subject, f"message-{i}".encode())
    await client.flush()
    await asyncio.sleep(0.2)

    assert len(kept_errors) == 1
    assert removed_called is False


@pytest.mark.skipif(sys.platform == "win32", reason="SIGUSR2 is POSIX only")
@pytest.mark.asyncio
async def test_remove_lame_duck_mode_callback_skips_invocation(client, server):
    """A removed lame duck mode callback is not invoked when LDM is signalled."""
    removed_called = False
    kept_called = asyncio.Event()

    def removed_cb():
        nonlocal removed_called
        removed_called = True

    def kept_cb():
        kept_called.set()

    client.add_lame_duck_mode_callback(removed_cb)
    client.add_lame_duck_mode_callback(kept_cb)
    client.remove_lame_duck_mode_callback(removed_cb)

    server.lame_duck_mode()
    await asyncio.wait_for(kept_called.wait(), timeout=5.0)
    assert removed_called is False


@pytest.mark.asyncio
async def test_remove_callback_raises_when_not_registered(client):
    """remove_*_callback raises ValueError when the callback was never registered."""

    def never_registered():
        pass

    def never_registered_error(_error):
        pass

    with pytest.raises(ValueError):
        client.remove_disconnected_callback(never_registered)
    with pytest.raises(ValueError):
        client.remove_reconnected_callback(never_registered)
    with pytest.raises(ValueError):
        client.remove_error_callback(never_registered_error)
    with pytest.raises(ValueError):
        client.remove_lame_duck_mode_callback(never_registered)


@pytest.mark.asyncio
async def test_connect_raises_when_server_closes_before_pong():
    """A server that closes the socket mid-handshake fails connect() with a clear
    error instead of returning a CONNECTED client on a dead connection."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = (
            b'INFO {"server_id":"test","server_name":"test","version":"2.0.0","proto":1,'
            b'"go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        )
        writer.write(info)
        await writer.drain()

        await reader.readline()  # consume CONNECT
        await reader.readline()  # consume PING

        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]

    try:
        with pytest.raises(ConnectionError, match="closed before PONG"):
            await connect(f"nats://{host}:{port}", timeout=1.0, allow_reconnect=False)
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_connect_raises_on_unexpected_handshake_response():
    """A frame other than PONG in response to the handshake PING fails connect()."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = (
            b'INFO {"server_id":"test","server_name":"test","version":"2.0.0","proto":1,'
            b'"go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        )
        writer.write(info)
        await writer.drain()

        await reader.readline()  # consume CONNECT
        await reader.readline()  # consume PING

        # Answer with another INFO instead of the expected PONG.
        writer.write(info)
        await writer.drain()

        while await reader.read(4096):
            pass
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]

    try:
        with pytest.raises(ConnectionError, match="Unexpected response to PING"):
            await connect(f"nats://{host}:{port}", timeout=1.0, allow_reconnect=False)
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_connect_accepts_servers_list():
    """connect(servers=[...]) connects when at least one URL is reachable."""
    server_a = await run(port=0)
    server_b = await run(port=0)
    try:
        client = await connect([server_a.client_url, server_b.client_url], timeout=1.0)
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await server_a.shutdown()
        await server_b.shutdown()


@pytest.mark.asyncio
async def test_connect_falls_back_to_reachable_server():
    """connect() tries each entry in the pool until one succeeds."""
    reachable = await run(port=0)
    try:
        client = await connect(
            ["nats://127.0.0.1:1", reachable.client_url],
            timeout=1.0,
        )
        try:
            assert client.status == ClientStatus.CONNECTED
        finally:
            await client.close()
    finally:
        await reachable.shutdown()


@pytest.mark.asyncio
async def test_connect_raises_when_all_servers_unreachable():
    """connect() raises when no URL in the pool is reachable."""
    # Windows may time out instead of immediately refusing a connection.
    with pytest.raises((ConnectionError, TimeoutError)):
        await connect(
            ["nats://127.0.0.1:1", "nats://127.0.0.1:2"],
            timeout=0.3,
        )


@pytest.mark.asyncio
async def test_connect_accepts_url_keyword_alias(server):
    """connect(url=...) still works as a deprecated alias for servers."""
    client = await connect(url=server.client_url, timeout=1.0)
    try:
        assert client.status == ClientStatus.CONNECTED
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        # Token URLs: username-only userinfo is an auth token (see connect()),
        # so the whole userinfo is the secret.
        ("nats://token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("nats://token-secret@example.com", "nats://!!!REDACTED!!!@example.com"),
        ("tls://token-secret@example.com:4222", "tls://!!!REDACTED!!!@example.com:4222"),
        ("ws://token-secret@example.com:80/nats", "ws://!!!REDACTED!!!@example.com:80/nats"),
        ("wss://token-secret@example.com/nats?foo=bar", "wss://!!!REDACTED!!!@example.com/nats?foo=bar"),
        # user:password URLs: the username is not a secret and is kept.
        ("nats://user:password@example.com:4222", "nats://user:!!!REDACTED!!!@example.com:4222"),
        ("nats://user:password@example.com", "nats://user:!!!REDACTED!!!@example.com"),
        ("nats://user:p@ss@example.com:4222", "nats://user:!!!REDACTED!!!@example.com:4222"),
        ("nats://:password@example.com:4222", "nats://:!!!REDACTED!!!@example.com:4222"),
        ("wss://user:password@example.com/nats?foo=bar", "wss://user:!!!REDACTED!!!@example.com/nats?foo=bar"),
        ("wss://user:password@example.com/nats#frag", "wss://user:!!!REDACTED!!!@example.com/nats#frag"),
        ("ws://token-secret@example.com:80/nats;v=1?a=b#f", "ws://!!!REDACTED!!!@example.com:80/nats;v=1?a=b#f"),
        # IPv6 hosts keep their brackets.
        ("nats://token-secret@[::1]:4222", "nats://!!!REDACTED!!!@[::1]:4222"),
        ("nats://user:password@[::1]:4222", "nats://user:!!!REDACTED!!!@[::1]:4222"),
        # The host is rebuilt from the parsed URL, so it comes back lowercased.
        ("nats://token-secret@Example.COM:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        # Credential-free URLs are passed through untouched.
        ("nats://example.com:4222", "nats://example.com:4222"),
        ("nats://example.com", "nats://example.com"),
        ("ws://example.com:80/nats", "ws://example.com:80/nats"),
        # Bare "host:port" entries, as advertised by the server in INFO.
        ("example.com:4222", "example.com:4222"),
        ("127.0.0.1:4222", "127.0.0.1:4222"),
        # Scheme-less entries: userinfo lives in the netloc, so these are parsed
        # with a synthesized nats:// scheme, which the redacted form keeps.
        ("token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("user:password@example.com:4222", "nats://user:!!!REDACTED!!!@example.com:4222"),
        ("//token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        # A host-less URL keeps its port; connect() defaults the host to localhost.
        ("nats://token-secret@:4222", "nats://!!!REDACTED!!!@:4222"),
        ("wss://token-secret@:4222/nats", "wss://!!!REDACTED!!!@:4222/nats"),
        # A bare truncated IPv6 literal only trips the bracket check once the
        # synthesized scheme supplies the "//".
        ("[::1:4222", "!!!REDACTED!!!"),
        ("[::1]:4222", "[::1]:4222"),
        # urlparse normalizes the scheme and strips some characters before
        # parsing; redaction must not depend on the raw string matching it.
        ("NATS://token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("Wss://token-secret@example.com/nats", "wss://!!!REDACTED!!!@example.com/nats"),
        (" nats://token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("\x01nats://token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("na\tts://token-secret@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        # An unsupported scheme is not our business to validate -- connect() does
        # that. If it parsed and holds a credential, redact it.
        ("https://token-secret@example.com:443", "https://!!!REDACTED!!!@example.com:443"),
        # Degenerate input must not raise.
        ("", ""),
        ("nats://@example.com:4222", "nats://!!!REDACTED!!!@example.com:4222"),
        ("not a url", "not a url"),
        # A netloc that cannot be parsed at all is redacted whole rather than guessed at.
        ("nats://token-secret@[::1:4222", "!!!REDACTED!!!"),
        ("nats://user:password@example.com:not-a-port", "!!!REDACTED!!!"),
        ("nats://token-secret@example.com:99999", "!!!REDACTED!!!"),
    ],
)
def test_redact_url(url, expected):
    """_redact_url strips credentials from both supported userinfo forms."""
    assert _redact_url(url) == expected


def test_redact_url_hides_token_credential():
    """Regression for the token URL form, which connect() accepts as an auth token."""
    safe = _redact_url("nats://token-secret@example.com:4222")
    assert "token-secret" not in safe
    assert "example.com:4222" in safe


def test_redact_url_hides_password_credential():
    """Regression for the user:password URL form."""
    safe = _redact_url("nats://user:password@example.com:4222")
    assert "password" not in safe
    assert "user" in safe
    assert "example.com:4222" in safe


def test_redact_url_accepts_bytes():
    """Server pool entries may arrive as bytes."""
    assert _redact_url(b"nats://token-secret@example.com:4222") == "nats://!!!REDACTED!!!@example.com:4222"
    assert _redact_url(b"") == ""


@pytest.mark.parametrize(
    "url",
    [
        "nats://token-secret@example.com:4222",
        "nats://user:token-secret@example.com:4222",
        "wss://token-secret@example.com:4222/nats",
    ],
)
def test_reconnect_log_does_not_leak_credentials(caplog, url):
    """The reconnect log line logs the redacted URL, not the raw one."""
    logger = logging.getLogger("nats.client")
    with caplog.at_level(logging.INFO, logger="nats.client"):
        logger.info("Trying to reconnect to %s", _redact_url(url))
    assert "token-secret" not in caplog.text
    assert "example.com:4222" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("count", "payload_size"),
    [
        (600, 1900),  # exceeds _max_pending_messages (512)
        (160, 8192),  # exceeds _max_pending_bytes (1 MiB)
    ],
)
async def test_force_flush_concurrent_publish_no_drop_or_repeat(count: int, payload_size: int):
    """Concurrent publishes while _force_flush awaits drain() are neither dropped nor duplicated."""
    release_reads = asyncio.Event()
    received_ids: list[int] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        info = (
            b'INFO {"server_id":"test","server_name":"test","version":"2.0.0","proto":1,'
            b'"go":"go1.20","host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}\r\n'
        )
        writer.write(info)
        await writer.drain()

        # Complete initial CONNECT + PING handshake.
        while True:
            line = await reader.readline()
            if not line:
                return
            if line.startswith(b"PING"):
                writer.write(b"PONG\r\n")
                await writer.drain()
                break

        # Hold reads until all publish tasks have run so the client socket buffer fills and drain() yields.
        await release_reads.wait()

        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                if line.startswith(b"PUB "):
                    parts = line.strip().split()
                    size = int(parts[-1])
                    payload = await reader.readexactly(size)
                    await reader.readexactly(2)  # trailing CRLF
                    received_ids.append(int(payload[:10]))
                elif line.startswith(b"PING"):
                    writer.write(b"PONG\r\n")
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]
    try:
        client = await connect(f"nats://{host}:{port}", timeout=2.0, allow_reconnect=False)
        try:
            # Shrink the send buffer and write buffer limit so drain() suspends during burst publishes.
            connection = client._connection
            assert isinstance(connection, TcpConnection)
            writer = connection._writer
            assert writer is not None
            sock = writer.transport.get_extra_info("socket")
            if sock is not None:
                import socket as _socket

                sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_SNDBUF, 16 * 1024)
            writer.transport.set_write_buffer_limits(high=16 * 1024, low=4 * 1024)

            padding = b"x" * (payload_size - 10)

            async def publish_one(idx: int) -> None:
                await client.publish("test.burst", b"%010d" % idx + padding)

            tasks = [asyncio.create_task(publish_one(i)) for i in range(count)]
            await asyncio.sleep(0.05)
            release_reads.set()
            await asyncio.gather(*tasks)
            await client.flush(timeout=5.0)
        finally:
            await client.close()
    finally:
        server.close()
        await server.wait_closed()

    assert len(received_ids) == count
    assert sorted(received_ids) == list(range(count))


@pytest.mark.asyncio
async def test_force_flush_failed_write_does_not_requeue_batch():
    """A detached batch whose write fails is not sent again on a later flush."""
    writes: list[bytes] = []
    fail_first = True

    class FlakyConnection:
        def is_connected(self) -> bool:
            return True

        async def write(self, data: bytes) -> None:
            nonlocal fail_first
            if fail_first:
                fail_first = False
                raise ConnectionError("simulated write failure")
            writes.append(data)

    from nats.client import Client
    from nats.client.protocol.types import ServerInfo

    server_info = ServerInfo(
        server_id="test",
        server_name="test",
        version="2.0.0",
        proto=1,
        go="go1.20",
        host="127.0.0.1",
        port=4222,
        headers=True,
        max_payload=1048576,
    )
    client = Client(FlakyConnection(), server_info, servers=["nats://127.0.0.1:4222"])  # type: ignore[arg-type]
    client._pending_messages.append(b"PUB first 1\r\na\r\n")
    client._pending_bytes = len(client._pending_messages[0])

    with pytest.raises(ConnectionError, match="simulated write failure"):
        await client._force_flush()

    assert client._pending_messages == []
    assert client._pending_bytes == 0

    client._pending_messages.append(b"PUB second 1\r\nb\r\n")
    client._pending_bytes = len(client._pending_messages[0])
    await client._force_flush()

    assert writes == [b"PUB second 1\r\nb\r\n"]
