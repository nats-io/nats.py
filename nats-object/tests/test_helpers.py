"""Convenience methods for in-memory objects and streamed files."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from nats.jetstream import JetStream
from nats.object import DEFAULT_CHUNK_SIZE, DigestMismatchError, ObjectInfo, create_object_store


async def test_text_and_bytes(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    text = "café ☕"
    info = await store.put_string("menu", text)
    assert info.size == len(text.encode())
    assert await store.get_bytes("menu") == text.encode()
    assert await store.get_string("menu") == text

    await store.put_string("menu", "café", encoding="latin-1")
    assert await store.get_bytes("menu") == "café".encode("latin-1")
    assert await store.get_string("menu", encoding="latin-1") == "café"
    with pytest.raises(UnicodeDecodeError):
        await store.get_string("menu")


@pytest.mark.parametrize("size", [0, DEFAULT_CHUNK_SIZE * 2 + 1])
async def test_file_round_trip(jetstream: JetStream, tmp_path: Path, size: int) -> None:
    store = await create_object_store(jetstream, bucket="files")
    source = tmp_path / "source.bin"
    target = tmp_path / "target.bin"
    source.write_bytes(b"\xff" * size)
    target.write_bytes(b"previous contents")

    info = await store.put_file(source)
    assert info.name == source.name
    assert info.size == size
    await store.get_file(info.name, str(target))
    assert target.read_bytes() == source.read_bytes()
    assert set(tmp_path.iterdir()) == {source, target}

    renamed = await store.put_file(str(source), name="archive/source")
    assert renamed.name == "archive/source"
    assert await store.get_bytes(renamed.name) == source.read_bytes()


async def test_failed_verification_preserves_destination(jetstream: JetStream, tmp_path: Path) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("a", b"x" * (DEFAULT_CHUNK_SIZE + 1))
    stream = await jetstream.get_stream("OBJ_files")
    msg = await stream.get_last_message_for_subject("$O.files.M.YQ==")
    await jetstream.publish(msg.subject, json.dumps(json.loads(msg.data) | {"digest": "SHA-256=invalid"}).encode())

    target = tmp_path / "target.bin"
    target.write_bytes(b"original")
    with pytest.raises(DigestMismatchError):
        await store.get_file("a", target)
    assert target.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [target]
    assert (await stream.get_info()).state.consumer_count == 0


async def test_cancelled_download_removes_partial_file(
    jetstream: JetStream, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("file", b"contents")
    writing = asyncio.Event()

    async def interrupted_read(info: ObjectInfo) -> AsyncIterator[bytes]:
        yield b"partial"
        writing.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(store, "_read_chunks", interrupted_read)
    task = asyncio.create_task(store.get_file("file", tmp_path / "target.bin"))
    await asyncio.wait_for(writing.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not list(tmp_path.iterdir())
