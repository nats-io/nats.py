"""ADR-20 wire format and interoperability with nats.go."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime

import pytest
from nats.jetstream import JetStream
from nats.object import LinkError, ObjectLink, ObjectMeta, ObjectMetaOptions, create_object_store

# SHA-256 of b"abcdef", including both URL-safe characters and trailing padding.
DIGEST = "SHA-256=vvV-x_U6bUC-tkCngKY5yDvCmsipgW8fxsXG3Nk8RyE="


async def test_put_wire_format(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    meta = ObjectMeta("📦", description="box", headers={"X-Tag": ["one", "two"]}, metadata={"owner": "ops"})
    before = datetime.now(UTC)
    info = await store.put(meta, b"abcdef")
    assert before <= info.modified <= datetime.now(UTC)
    assert info.modified.tzinfo == UTC
    assert re.fullmatch(r"[A-Za-z0-9]{22}", info.nuid)

    stream = await jetstream.get_stream("OBJ_files")
    chunk = await stream.get_last_message_for_subject(f"$O.files.C.{info.nuid}")
    assert chunk.data == b"abcdef"
    message = await stream.get_last_message_for_subject("$O.files.M.8J-Tpg==")
    assert message.headers and message.headers["Nats-Rollup"] == "sub"
    assert json.loads(message.data) == {
        "bucket": "files",
        "name": "📦",
        "nuid": info.nuid,
        "size": 6,
        "chunks": 1,
        "digest": DIGEST,
        "description": "box",
        "headers": {"X-Tag": ["one", "two"]},
        "metadata": {"owner": "ops"},
        "options": {"max_chunk_size": 128 * 1024},
    }


async def test_read_go_object(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    nuid = "0123456789abcdefghijkl"
    for chunk in (b"abc", b"def"):
        await jetstream.publish(f"$O.files.C.{nuid}", chunk)
    # Go serializes its zero time. ADR-20 requires using the server's timestamp.
    meta = {
        "name": "π",
        "bucket": "files",
        "nuid": nuid,
        "size": 6,
        "chunks": 2,
        "digest": DIGEST,
        "mtime": "0001-01-01T00:00:00Z",
        "headers": {"X-Tag": ["one", "two"]},
        "options": {"max_chunk_size": 3},
    }
    subject = "$O.files.M.z4A="
    await jetstream.publish(subject, json.dumps(meta).encode(), headers={"Nats-Rollup": "sub"})
    stream = await jetstream.get_stream("OBJ_files")
    message = await stream.get_last_message_for_subject(subject)

    result = await store.get("π")
    assert result.info.modified == message.time
    assert result.info.headers == meta["headers"]
    assert result.info.options.max_chunk_size == 3
    assert await result.read() == b"abcdef"


async def test_update_meta_preserves_user_metadata_and_chunk_size(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    meta = ObjectMeta("file", metadata={"owner": "ops"}, options=ObjectMetaOptions(max_chunk_size=3))
    await store.put(meta, b"abcdef")
    update = ObjectMeta(
        "file",
        description="updated",
        headers={"X-Tag": ["one", "two"]},
        metadata={"owner": "other"},
        options=ObjectMetaOptions(max_chunk_size=6),
    )
    await store.update_meta("file", update)
    info = await store.get_info("file")
    assert info.description == "updated"
    assert info.headers == update.headers
    assert info.metadata == {"owner": "ops"}
    assert info.options.max_chunk_size == 3


async def test_renamed_link_resolves_across_buckets(jetstream: JetStream) -> None:
    files = await create_object_store(jetstream, bucket="files")
    links = await create_object_store(jetstream, bucket="links")
    target = await files.put("file", b"data")
    link = await links.add_link("alias", target)
    assert re.fullmatch(r"[A-Za-z0-9]{22}", link.nuid)
    assert link.modified.tzinfo == UTC

    await links.update_meta("alias", ObjectMeta("file", description="pointer"))
    info = await links.get_info("file")
    assert info.options.link == ObjectLink(bucket="files", name="file")
    assert info.description == "pointer"
    result = await links.get("file")
    assert result.info.bucket == "files"
    assert await result.read() == b"data"


async def test_get_rejects_bucket_link(jetstream: JetStream) -> None:
    files = await create_object_store(jetstream, bucket="files")
    links = await create_object_store(jetstream, bucket="links")
    await links.add_bucket_link("directory", files)
    with pytest.raises(LinkError):
        await links.get("directory")


async def test_get_rejects_cyclic_links(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    # Simulate a cycle written by another client without relying on add_link accepting a link.
    for name, encoded, target in (("one", "b25l", "two"), ("two", "dHdv", "one")):
        meta = {
            "name": name,
            "bucket": "files",
            "nuid": "0" * 19 + name,
            "size": 0,
            "chunks": 0,
            "options": {"link": {"bucket": "files", "name": target}},
        }
        await jetstream.publish(f"$O.files.M.{encoded}", json.dumps(meta).encode())
    async with asyncio.timeout(3):
        with pytest.raises(LinkError):
            await store.get("one")
