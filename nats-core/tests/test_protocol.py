"""Tests for NATS protocol message parsing and command encoding."""

import asyncio
import json

import pytest
from nats.client.protocol.command import (
    encode_connect,
    encode_headers,
    encode_hpub,
    encode_ping,
    encode_pong,
    encode_pub,
    encode_sub,
    encode_unsub,
)
from nats.client.protocol.message import (
    Err,
    ParseError,
    parse,
    parse_err,
    parse_headers,
    parse_hmsg,
    parse_info,
    parse_msg,
)
from nats.client.protocol.types import ConnectInfo


@pytest.mark.asyncio
async def test_parse_msg():
    """Test parsing MSG messages."""
    # Test valid MSG without reply
    reader = asyncio.StreamReader()
    reader.feed_data(b"hello\r\n")
    reader.feed_eof()

    msg = await parse_msg(reader, [b"foo.bar", b"1", b"5"])
    assert msg.subject == "foo.bar"
    assert msg.sid == "1"
    assert msg.reply is None
    assert msg.payload == b"hello"

    # Test valid MSG with reply
    reader = asyncio.StreamReader()
    reader.feed_data(b"hello\r\n")
    reader.feed_eof()

    msg = await parse_msg(reader, [b"foo.bar", b"1", b"reply.to", b"5"])
    assert msg.subject == "foo.bar"
    assert msg.sid == "1"
    assert msg.reply == "reply.to"
    assert msg.payload == b"hello"

    # Test invalid size
    reader = asyncio.StreamReader()
    with pytest.raises(ValueError):
        await parse_msg(reader, [b"foo.bar", b"1", b"invalid"])

    # Test not enough arguments
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="Invalid MSG: not enough arguments"):
        await parse_msg(reader, [b"foo.bar", b"1"])

    # Test payload too large
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="Payload too large"):
        await parse_msg(reader, [b"foo.bar", b"1", b"67108865"])


@pytest.mark.asyncio
async def test_parse_hmsg():
    """Test parsing HMSG messages."""
    # Test valid HMSG
    reader = asyncio.StreamReader()
    header_data = b"NATS/1.0\r\n\r\n"
    payload = b"hello"
    reader.feed_data(header_data + payload + b"\r\n")
    reader.feed_eof()

    header_size = len(header_data)
    total_size = header_size + len(payload)
    msg = await parse_hmsg(reader, [b"foo.bar", b"1", b"reply.to", str(header_size).encode(), str(total_size).encode()])
    assert msg.subject == "foo.bar"
    assert msg.sid == "1"
    assert msg.reply == "reply.to"
    assert msg.payload == b"hello"
    assert msg.headers == {}
    assert msg.header_error is None

    # Test invalid sizes
    reader = asyncio.StreamReader()
    with pytest.raises(ValueError):
        await parse_hmsg(reader, [b"foo.bar", b"1", b"reply.to", b"invalid", b"52"])

    # Test header size too large
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="Headers too large"):
        await parse_hmsg(reader, [b"foo.bar", b"1", b"reply.to", b"65537", b"65538"])

    # Test total size too large
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="Total message too large"):
        await parse_hmsg(reader, [b"foo.bar", b"1", b"reply.to", b"10", b"67108865"])

    # Test not enough arguments
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="Invalid HMSG: not enough arguments"):
        await parse_hmsg(reader, [b"foo.bar", b"1", b"10"])


@pytest.mark.asyncio
async def test_parse_hmsg_malformed_headers_keeps_stream_in_step():
    """A malformed header block yields the message without headers and leaves
    the reader positioned at the next protocol line."""
    reader = asyncio.StreamReader()
    header_data = b"NATS/1.0\r\nno colon here\r\n\r\n"
    payload = b"hello"
    reader.feed_data(header_data + payload + b"\r\nPING\r\n")
    reader.feed_eof()

    header_size = len(header_data)
    total_size = header_size + len(payload)
    msg = await parse_hmsg(reader, [b"foo.bar", b"1", str(header_size).encode(), str(total_size).encode()])
    assert msg.payload == b"hello"
    assert msg.headers == {}
    assert msg.status_code is None
    assert msg.header_error is not None
    assert "missing ':'" in msg.header_error
    assert await reader.readline() == b"PING\r\n"


@pytest.mark.asyncio
async def test_parse_hmsg_header_size_exceeds_total_size():
    """Sizes that cannot frame a message are a protocol error."""
    reader = asyncio.StreamReader()
    with pytest.raises(ParseError, match="exceeds total size"):
        await parse_hmsg(reader, [b"foo.bar", b"1", b"20", b"10"])


def test_parse_headers():
    """Test parsing message headers."""
    # Test valid headers
    header_data = b"NATS/1.0\r\nfoo: bar\r\nmulti: val1\r\nmulti: val2\r\n\r\n"
    headers, status_code, status_description = parse_headers(header_data)
    assert headers == {
        "foo": ["bar"],
        "multi": ["val1", "val2"],
    }
    assert status_code is None
    assert status_description is None

    # Test headers with status
    header_data_with_status = b"NATS/1.0 503 No Responders\r\nfoo: bar\r\n\r\n"
    headers, status_code, status_description = parse_headers(header_data_with_status)
    assert headers == {"foo": ["bar"]}
    assert status_code == "503"
    assert status_description == "No Responders"

    # Test status only (no headers)
    status_data = b"NATS/1.0 503\r\n\r\n"
    headers, status_code, status_description = parse_headers(status_data)
    assert headers == {}
    assert status_code == "503"
    assert status_description is None

    # Test missing version
    with pytest.raises(ParseError, match="Invalid header format"):
        parse_headers(b"foo: bar\r\n\r\n")

    # Test invalid encoding
    with pytest.raises(ParseError, match="Invalid header encoding"):
        parse_headers(b"\xff\xff")


def test_encode_connect():
    """Test encoding CONNECT command."""
    info = ConnectInfo(
        verbose=False,
        pedantic=False,
        tls_required=False,
        lang="python",
        version="0.1.0",
        protocol=1,
        echo=True,
        no_responders=False,
        headers=True,
    )
    command = encode_connect(info)
    assert command.startswith(b"CONNECT {")
    assert command.endswith(b"}\r\n")

    # Verify JSON is valid
    json_str = command[8:-2].decode()
    data = json.loads(json_str)
    assert data["lang"] == "python"
    assert data["version"] == "0.1.0"
    assert data["protocol"] == 1
    assert data["headers"] is True


def test_encode_pub():
    """Test encoding PUB command."""
    # Test without reply
    command = encode_pub(b"foo.bar", b"hello")
    assert command == b"PUB foo.bar 5\r\nhello\r\n"

    # Test with reply
    command = encode_pub(b"foo.bar", b"hello", reply=b"reply.to")
    assert command == b"PUB foo.bar reply.to 5\r\nhello\r\n"


def test_encode_hpub():
    """Test encoding HPUB command."""
    headers = {"foo": "bar", "multi": ["val1", "val2"]}
    payload = b"hello"
    header_data = encode_headers(headers)

    # Test without reply
    command = encode_hpub(b"foo.bar", payload, header_data=header_data)
    assert isinstance(command, bytes)
    assert command.startswith(b"HPUB foo.bar")
    assert b"NATS/1.0\r\n" in command
    assert command.endswith(b"hello\r\n")
    # Verify headers are present
    assert b"foo: bar" in command
    assert b"multi: val1" in command
    assert b"multi: val2" in command

    # Test with reply
    command = encode_hpub(b"foo.bar", payload, reply=b"reply.to", header_data=header_data)
    assert isinstance(command, bytes)
    assert command.startswith(b"HPUB foo.bar reply.to")
    assert b"NATS/1.0\r\n" in command
    assert command.endswith(b"hello\r\n")
    # Verify headers are present
    assert b"foo: bar" in command
    assert b"multi: val1" in command
    assert b"multi: val2" in command


@pytest.mark.parametrize(
    "key",
    [
        pytest.param("", id="empty"),
        pytest.param("foo bar", id="embedded_space"),
        pytest.param(" foo", id="leading_space"),
        pytest.param("foo:bar", id="colon"),
        pytest.param("foo\r\nbar", id="crlf_injection"),
        pytest.param("(foo)", id="separator"),
        pytest.param("foo/bar", id="slash"),
        pytest.param("f\u00f6\u00f6", id="non_ascii"),
    ],
)
def test_encode_headers_rejects_invalid_key(key):
    """Header keys must be printable ASCII without separator characters."""
    with pytest.raises(ValueError, match="invalid header key"):
        encode_headers({key: "value"})


def test_encode_headers_accepts_token_characters():
    """Every RFC 7230 token character is a valid header key."""
    key = "!#$%&'*+-.^_`|~0123456789AZaz"
    assert encode_headers({key: "v"}) == f"NATS/1.0\r\n{key}: v\r\n\r\n".encode()


def test_encode_headers_sanitizes_value():
    """Values are trimmed and CR/LF cannot terminate the header line."""
    header_data = encode_headers({"foo": "  bar\r\nInjected: yes\n  ", "multi": ["a\r", "\nb"], "nul": "a\0b"})
    assert header_data == b"NATS/1.0\r\nfoo: bar  Injected: yes\r\nmulti: a\r\nmulti: b\r\nnul: a b\r\n\r\n"


def test_encode_sub():
    """Test encoding SUB command."""
    # Test without queue group
    command = encode_sub("foo.bar", "1")
    assert command == b"SUB foo.bar 1\r\n"

    # Test with queue group
    command = encode_sub("foo.bar", "1", "queue")
    assert command == b"SUB foo.bar queue 1\r\n"


def test_encode_unsub():
    """Test encoding UNSUB command."""
    # Test without max messages
    command = encode_unsub("1")
    assert command == b"UNSUB 1\r\n"

    # Test with max messages
    command = encode_unsub("1", 5)
    assert command == b"UNSUB 1 5\r\n"


def test_encode_ping():
    """Test encoding PING command."""
    command = encode_ping()
    assert command == b"PING\r\n"


def test_encode_pong():
    """Test encoding PONG command."""
    command = encode_pong()
    assert command == b"PONG\r\n"


def test_parse_headers_unicode_error():
    """Test parsing headers with invalid UTF-8."""
    # Invalid UTF-8 in headers
    with pytest.raises(ParseError, match="Invalid header encoding"):
        parse_headers(b"NATS/1.0\r\n\xff\xfe\r\n\r\n")


def test_parse_headers_missing_colon():
    """Test parsing header line without colon."""
    with pytest.raises(ParseError, match="Invalid header line"):
        parse_headers(b"NATS/1.0\r\nInvalidHeaderLine\r\n\r\n")


@pytest.mark.asyncio
async def test_parse_info_missing_json():
    """Test parsing INFO message without JSON data."""
    with pytest.raises(ParseError, match="INFO message missing JSON data"):
        await parse_info([])


@pytest.mark.asyncio
async def test_parse_info_invalid_json():
    """Test parsing INFO message with invalid JSON."""
    with pytest.raises(ParseError, match="Invalid INFO JSON"):
        await parse_info([b"not-valid-json"])


@pytest.mark.asyncio
async def test_parse_err_missing_text():
    """Test parsing ERR message without error text."""
    with pytest.raises(ParseError, match="ERR message missing error text"):
        await parse_err([])


@pytest.mark.asyncio
async def test_parse_err_with_quotes():
    """Test parsing ERR message with quoted text."""
    err = await parse_err([b"'Permission", b"Denied'"])
    assert err.op == "ERR"
    assert err.error == "Permission Denied"


@pytest.mark.asyncio
async def test_parse_err_without_quotes():
    """Test parsing ERR message without quotes."""
    err = await parse_err([b"Unknown", b"Protocol", b"Error"])
    assert err.op == "ERR"
    assert err.error == "Unknown Protocol Error"


@pytest.mark.asyncio
async def test_parse_ping_message():
    """Test parsing PING message through parse() function."""
    reader = asyncio.StreamReader()
    reader.feed_data(b"PING\r\n")
    reader.feed_eof()

    msg = await parse(reader)
    assert msg is not None
    assert msg.op == "PING"


@pytest.mark.asyncio
async def test_parse_pong_message():
    """Test parsing PONG message through parse() function."""
    reader = asyncio.StreamReader()
    reader.feed_data(b"PONG\r\n")
    reader.feed_eof()

    msg = await parse(reader)
    assert msg is not None
    assert msg.op == "PONG"


@pytest.mark.asyncio
async def test_parse_unknown_operation():
    """Test parsing unknown operation raises ParseError."""
    reader = asyncio.StreamReader()
    reader.feed_data(b"UNKNOWN\r\n")
    reader.feed_eof()

    with pytest.raises(ParseError, match="Unknown operation"):
        await parse(reader)


@pytest.mark.asyncio
async def test_parse_control_line_too_long():
    """Test parsing control line that exceeds max length."""
    reader = asyncio.StreamReader()
    # Create a control line longer than MAX_CONTROL_LINE (4096)
    reader.feed_data(b"MSG " + b"x" * 4096 + b"\r\n")
    reader.feed_eof()

    with pytest.raises(ParseError, match="Control line too long"):
        await parse(reader)


@pytest.mark.asyncio
async def test_parse_err_message():
    """Test parsing ERR message through parse() function."""
    reader = asyncio.StreamReader()
    reader.feed_data(b"ERR 'Unknown Protocol'\r\n")
    reader.feed_eof()

    msg = await parse(reader)
    assert isinstance(msg, Err)
    assert msg.error == "Unknown Protocol"
