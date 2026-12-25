import asyncio
import json
import subprocess
import sys

import pytest

nkeys_installed = None

try:
    import nkeys

    nkeys_installed = True
except ModuleNotFoundError:
    nkeys_installed = False

from nats.aio.client import Client as NATS
from nats.aio.client import RawCredentials
from nats.aio.errors import *
from nats.errors import *

from tests.utils import (
    NkeysServerTestCase,
    TrustedServerTestCase,
    async_test,
    get_config_file,
)


@pytest.mark.parametrize("credential_kind", ["raw", "str", "path"])
@pytest.mark.parametrize(
    "contents",
    ["", "-----BEGIN USER NKEY SEED-----\nsynthetic-seed\n------END USER NKEY SEED------\n"],
)
def test_user_credentials_without_jwt_marker(tmp_path, credential_kind, contents):
    credentials = tmp_path / "test.creds"
    credentials.write_bytes(contents.encode())

    # Run in a child process because a regression blocks synchronously at EOF;
    # an asyncio timeout cannot interrupt the credential callback.
    script = """
import sys
from pathlib import Path
from nats.aio.client import Client, RawCredentials
from nats.errors import InvalidUserCredentialsError

kind, contents, filename = sys.argv[1:]
credentials = {"raw": RawCredentials(contents), "str": filename, "path": Path(filename)}[kind]
try:
    Client()._read_creds_user_jwt(credentials)
except InvalidUserCredentialsError:
    pass
else:
    raise AssertionError("Expected InvalidUserCredentialsError for a missing JWT marker")
"""
    result = subprocess.run(
        [sys.executable, "-c", script, credential_kind, contents, str(credentials)],
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("credential_kind", ["raw", "str", "path"])
def test_user_credentials_jwt_marker_after_preamble(tmp_path, credential_kind):
    contents = "Test credentials\n\n-----BEGIN NATS USER JWT-----\nsynthetic-jwt\n------END NATS USER JWT------\n"
    filename = tmp_path / "test.creds"
    filename.write_bytes(contents.encode())
    credentials = {"raw": RawCredentials(contents), "str": str(filename), "path": filename}[credential_kind]

    assert NATS()._read_creds_user_jwt(credentials) == bytearray(b"synthetic-jwt")


@pytest.mark.parametrize("kind", ["path", "raw"])
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_private_key_decorated_user_seed(tmp_path, kind, newline):
    contents = newline.join(
        ["-----BEGIN USER PRIVATE KEY-----", "synthetic-seed", "------END USER PRIVATE KEY------", ""]
    )
    path = tmp_path / "user.creds"
    path.write_bytes(contents.encode())
    creds = path if kind == "path" else RawCredentials(contents)
    assert NATS()._read_creds_user_nkey(creds) == bytearray(b"synthetic-seed")


@pytest.mark.parametrize("kind", ["path", "raw"])
@pytest.mark.parametrize(
    "contents", ["-----BEGIN NATS USER JWT-----\nsynthetic-jwt\n", "-----BEGIN USER PRIVATE KEY-----\n"]
)
def test_user_credentials_without_seed(tmp_path, kind, contents):
    path = tmp_path / "user.creds"
    path.write_bytes(contents.encode())
    creds = path if kind == "path" else RawCredentials(contents)
    with pytest.raises(InvalidUserCredentialsError):
        NATS()._read_creds_user_nkey(creds)


class ClientNkeysAuthTest(NkeysServerTestCase):
    @async_test
    async def test_nkeys_connect(self):
        import os

        config_file = get_config_file("nkeys/foo-user.nk")
        seed = None
        with open(config_file, "rb") as f:
            seed = bytearray(os.fstat(f.fileno()).st_size)
            f.readinto(seed)
        args_list = [
            {"nkeys_seed": config_file},
            {"nkeys_seed_str": seed.decode()},
        ]
        for nkeys_args in args_list:
            if not nkeys_installed:
                pytest.skip("nkeys not installed")

            nc = NATS()

            future = asyncio.Future()

            async def error_cb(e):
                nonlocal future
                future.set_result(True)

            await nc.connect(
                ["nats://127.0.0.1:4222"],
                error_cb=error_cb,
                connect_timeout=10,
                allow_reconnect=False,
                **nkeys_args,
            )

            async def help_handler(msg):
                await nc.publish(msg.reply, b"OK!")

            await nc.subscribe("help", cb=help_handler)
            await nc.flush()
            msg = await nc.request("help", b"I need help")
            self.assertEqual(msg.data, b"OK!")

            await nc.subscribe("bar", cb=help_handler)
            await nc.flush()

            await asyncio.wait_for(future, 1)

            msg = await nc.request("help", b"I need help")
            self.assertEqual(msg.data, b"OK!")

            await nc.close()

    @async_test
    async def test_nkeys_connect_with_whitespace(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        import tempfile

        config_file = get_config_file("nkeys/foo-user.nk")
        with open(config_file, "rb") as f:
            seed = f.read()

        # Create a temp file with trailing newlines
        with tempfile.NamedTemporaryFile(suffix=".nk", delete=False) as tmp:
            tmp.write(seed + b"\n\n")
            tmp_path = tmp.name

        try:
            args_list = [
                {"nkeys_seed": tmp_path},
                {"nkeys_seed_str": seed.decode() + "\n\n"},
            ]
            for nkeys_args in args_list:
                nc = NATS()
                await nc.connect(
                    ["nats://127.0.0.1:4222"],
                    connect_timeout=10,
                    allow_reconnect=False,
                    **nkeys_args,
                )

                async def help_handler(msg):
                    await nc.publish(msg.reply, b"OK!")

                await nc.subscribe("help", cb=help_handler)
                await nc.flush()
                msg = await nc.request("help", b"I need help")
                self.assertEqual(msg.data, b"OK!")

                await nc.close()
        finally:
            import os

            os.unlink(tmp_path)


class ClientJWTAuthTest(TrustedServerTestCase):
    @async_test
    async def test_private_key_decorated_credentials_authenticate(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        with open(get_config_file("nkeys/foo-user.creds")) as f:
            creds = RawCredentials(f.read().replace("USER NKEY SEED", "USER PRIVATE KEY"))
        nc = NATS()
        try:
            await nc.connect(user_credentials=creds, allow_reconnect=False)
            await nc.flush()
        finally:
            await nc.close()

    @async_test
    async def test_nkeys_jwt_creds_user_connect(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        nc = NATS()

        async def error_cb(e):
            print("Async Error:", e, type(e))

        await nc.connect(
            ["nats://127.0.0.1:4222"],
            error_cb=error_cb,
            connect_timeout=5,
            user_credentials=get_config_file("nkeys/foo-user.creds"),
            allow_reconnect=False,
        )

        async def help_handler(msg):
            await nc.publish(msg.reply, b"OK!")

        await nc.subscribe("help", cb=help_handler)
        await nc.flush()
        msg = await nc.request("help", b"I need help")
        self.assertEqual(msg.data, b"OK!")
        await nc.close()

    @async_test
    async def test_nkeys_jwt_creds_user_connect_tuple(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        nc = NATS()

        async def error_cb(e):
            print("Async Error:", e, type(e))

        await nc.connect(
            ["nats://127.0.0.1:4222"],
            error_cb=error_cb,
            connect_timeout=5,
            user_credentials=(
                get_config_file("nkeys/foo-user.jwt"),
                get_config_file("nkeys/foo-user.nk"),
            ),
            allow_reconnect=False,
        )

        async def help_handler(msg):
            await nc.publish(msg.reply, b"OK!")

        await nc.subscribe("help", cb=help_handler)
        await nc.flush()
        msg = await nc.request("help", b"I need help")
        self.assertEqual(msg.data, b"OK!")
        await nc.close()

    @async_test
    async def test_nkeys_jwt_creds_bad_nkeys_connect(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        with self.assertRaises(InvalidUserCredentialsError):
            nc = NATS()
            await nc.connect(
                ["nats://127.0.0.1:4222"],
                connect_timeout=5,
                user_credentials=get_config_file("nkeys/bad-user.creds"),
                allow_reconnect=False,
            )

        with self.assertRaises(nkeys.ErrInvalidSeed):
            nc = NATS()
            await nc.connect(
                ["nats://127.0.0.1:4222"],
                connect_timeout=5,
                user_credentials=get_config_file("nkeys/bad-user2.creds"),
                allow_reconnect=False,
            )

    @async_test
    async def test_nkeys_jwt_creds_user_connect_with_token(self):
        """Regression for #739: token must not be dropped when user_credentials is set."""
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        nc = NATS()

        captured = []
        original_connect_command = nc._connect_command

        def spy():
            cmd = original_connect_command()
            captured.append(cmd)
            return cmd

        nc._connect_command = spy

        try:
            await nc.connect(
                ["nats://127.0.0.1:4222"],
                connect_timeout=5,
                user_credentials=get_config_file("nkeys/foo-user.creds"),
                token="my-auth-token",
                allow_reconnect=False,
            )
            self.assertEqual(len(captured), 1)
            cmd = captured[0]
            payload = cmd[len(b"CONNECT ") : -len(b"\r\n")]
            options = json.loads(payload.decode())
            self.assertEqual(options["auth_token"], "my-auth-token")
            self.assertIn("sig", options)
            self.assertIn("jwt", options)
        finally:
            await nc.close()

    @async_test
    async def test_nkeys_jwt_creds_user_connect_raw_credentials(self):
        if not nkeys_installed:
            pytest.skip("nkeys not installed")

        nc = NATS()

        async def error_cb(e):
            print("Async Error:", e, type(e))

        creds = RawCredentials(
            """
-----BEGIN NATS USER JWT-----
eyJ0eXAiOiJqd3QiLCJhbGciOiJlZDI1NTE5In0.eyJqdGkiOiJXTURGT1dHV1JGWkRGRFVSM0dPUkdESEtUTTdDUlZBVDQ1RkRFMllNRUY1N0VOQ0JBVFFRIiwiaWF0IjoxNTUzODQwOTQ0LCJpc3MiOiJBRDdTRUFOUzZCQ0JGNkZISUI3U1EzVUdKVlBXNTNCWE9BTFA3NVlYSkJCWFFMN0VBRkI2TkpOQSIsIm5hbWUiOiJmb28tdXNlciIsInN1YiI6IlVDSzVON042Nk9CT0lORlhBWUMyQUNKUVlGU09ENFZZTlU2QVBFSlRBVkZaQjJTVkhMS0dFVzdMIiwidHlwZSI6InVzZXIiLCJuYXRzIjp7InB1YiI6e30sInN1YiI6e319fQ.Vri09BN561m37GvuSWoGN9L9TSkwQbjC_jIv1BCJcoxZqNc_Pa7WbR12b3SAS4_Ip2D9-2HCwyYib1JUEIO8Bg
------END NATS USER JWT------

************************* IMPORTANT *************************
NKEY Seed printed below can be used to sign and prove identity.
NKEYs are sensitive and should be treated as secrets.

-----BEGIN USER NKEY SEED-----
SUAMLK2ZNL35WSMW37E7UD4VZ7ELPKW7DHC3BWBSD2GCZ7IUQQXZIORRBU
------END USER NKEY SEED------

*************************************************************
"""
        )

        await nc.connect(
            ["nats://127.0.0.1:4222"],
            error_cb=error_cb,
            connect_timeout=5,
            user_credentials=creds,
            allow_reconnect=False,
        )

        async def help_handler(msg):
            await nc.publish(msg.reply, b"OK!")

        await nc.subscribe("help", cb=help_handler)
        await nc.flush()
        msg = await nc.request("help", b"I need help")
        self.assertEqual(msg.data, b"OK!")
        await nc.close()
