"""Exercise competing writers, interrupted uploads and inconsistent streams."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from nats.client.errors import MaxPayloadError
from nats.jetstream import JetStream
from nats.jetstream.errors import JetStreamError
from nats.object import (
    DigestMismatchError,
    ObjectAlreadyExistsError,
    ObjectMeta,
    ObjectMetaOptions,
    ObjectNotFoundError,
    ObjectStore,
    ObjectStoreError,
    create_object_store,
    object_store,
)


@pytest.fixture(params=[True, False], ids=["atomic", "existing"])
async def store(jetstream: JetStream, request: pytest.FixtureRequest) -> ObjectStore:
    if request.param:
        return await create_object_store(jetstream, bucket="files")
    # Existing buckets, including those created by Go, may lack atomic publishing.
    await jetstream.create_stream(
        name="OBJ_files",
        subjects=["$O.files.C.>", "$O.files.M.>"],
        allow_rollup_hdrs=True,
        discard="new",
    )
    return await object_store(jetstream, "files")


async def test_reusing_old_name_cannot_purge_renamed_object(store: ObjectStore) -> None:
    original = await store.put("old", b"source")
    await store.put("new", b"previous destination")
    await store.delete("new")
    updated = await store.update_meta("old", ObjectMeta("new"))
    if (await store.status()).stream_info.config.allow_atomic:
        assert updated.nuid == original.nuid
    await store.put("old", b"replacement")
    await store.delete("old")
    assert await (await store.get("new")).read() == b"source"


@pytest.mark.parametrize("competing_name", ["old", "new"])
async def test_rename_race(
    jetstream: JetStream, store: ObjectStore, monkeypatch: pytest.MonkeyPatch, competing_name: str
) -> None:
    other = await object_store(jetstream, "files")
    await store.put("old", b"source")
    lookup = store._lookup

    async def race(name: str):
        result = await lookup(name)
        if name == "new":
            monkeypatch.setattr(store, "_lookup", lookup)
            if competing_name == "new":
                await other.put("new", b"winner")
            else:
                await other.update_meta("old", ObjectMeta("old", description="winner"))
        return result

    monkeypatch.setattr(store, "_lookup", race)
    error = ObjectAlreadyExistsError if competing_name == "new" else ObjectStoreError
    with pytest.raises(error):
        await store.update_meta("old", ObjectMeta("new"))
    assert await (await other.get("old")).read() == b"source"
    if competing_name == "new":
        assert await (await other.get("new")).read() == b"winner"
    else:
        assert (await other.get_info("old")).description == "winner"
        with pytest.raises(ObjectNotFoundError):
            await other.get_info("new")


async def test_racing_put_cleans_only_its_own_chunks(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    other = await object_store(jetstream, "files")

    async def source() -> AsyncIterator[bytes]:
        yield b"one"
        await other.put("name", b"winner")
        yield b"two"

    with pytest.raises(ObjectStoreError):
        await store.put(ObjectMeta("name", options=ObjectMetaOptions(max_chunk_size=3)), source())
    assert await (await store.get("name")).read() == b"winner"
    assert (await store.status()).stream_info.state.messages == 2


@pytest.mark.parametrize("failure", [ValueError, asyncio.CancelledError])
async def test_interrupted_put(jetstream: JetStream, failure: type[BaseException]) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("name", b"initial")

    async def source() -> AsyncIterator[bytes]:
        yield b"first"
        raise failure()

    with pytest.raises(failure):
        await store.put(ObjectMeta("name", options=ObjectMetaOptions(max_chunk_size=5)), source())
    assert await (await store.get("name")).read() == b"initial"
    assert (await store.status()).stream_info.state.messages == 2


async def test_lost_ack_does_not_purge_committed_chunks(jetstream: JetStream, monkeypatch: pytest.MonkeyPatch) -> None:
    store = await create_object_store(jetstream, bucket="files")
    publish = jetstream.publish

    async def lose_ack(subject, payload, **kwargs):
        ack = await publish(subject, payload, **kwargs)
        if subject.startswith("$O.files.M."):
            raise TimeoutError
        return ack

    monkeypatch.setattr(jetstream, "publish", lose_ack)
    with pytest.raises(TimeoutError):
        await store.put("name", b"committed")
    assert await (await store.get("name")).read() == b"committed"


async def test_multi_batch_read_and_early_close(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    payload = bytes(range(100))

    async def pieces() -> AsyncIterator[bytes]:
        yield payload[:1]
        yield b""
        yield payload[1:99]
        yield payload[99:]

    info = await store.put(ObjectMeta("file", options=ObjectMetaOptions(max_chunk_size=3)), pieces())
    assert info.chunks == 34
    async with await store.get("file") as result:
        async for chunk in result:
            assert chunk == payload[:3]
            break
    assert (await store.status()).stream_info.state.consumer_count == 0
    assert await (await store.get("file")).read() == payload
    assert (await store.status()).stream_info.state.consumer_count == 0


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"digest": "SHA-256=invalid"}, DigestMismatchError),
        ({"size": 1, "digest": ""}, ObjectStoreError),
        ({"chunks": 2, "digest": ""}, ObjectStoreError),
    ],
)
async def test_corrupt_object_fails_before_final_chunk(
    jetstream: JetStream, change: dict[str, object], error: type[Exception]
) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("a", b"data")
    stream = await jetstream.get_stream("OBJ_files")
    msg = await stream.get_last_message_for_subject("$O.files.M.YQ==")
    await jetstream.publish(msg.subject, json.dumps(json.loads(msg.data) | change).encode())
    result = await store.get("a")
    with pytest.raises(error):
        await anext(aiter(result))
    assert (await stream.get_info()).state.consumer_count == 0


async def test_invalid_id_cannot_purge_other_objects(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("safe", b"data")
    meta = {"bucket": "files", "name": "a", "nuid": ">", "chunks": 1, "size": 1}
    await jetstream.publish("$O.files.M.YQ==", json.dumps(meta).encode())
    with pytest.raises(ObjectStoreError):
        await store.delete("a")
    assert await (await store.get("safe")).read() == b"data"


async def test_failed_rename_preserves_source(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files", ttl=timedelta(minutes=10))
    await store.put("old", b"initial")
    await store.seal()
    with pytest.raises(JetStreamError):
        await store.update_meta("old", ObjectMeta("new"))
    assert await (await store.get("old")).read() == b"initial"
    with pytest.raises(ObjectNotFoundError):
        await store.get_info("new")


async def test_oversized_metadata_leaves_no_staged_chunks(jetstream: JetStream) -> None:
    store = await create_object_store(jetstream, bucket="files")
    await store.put("a", b"initial")
    with pytest.raises(MaxPayloadError):
        await store.put(ObjectMeta("a", description="x" * (1024 * 1024)), b"new")
    assert (await store.status()).stream_info.state.messages == 2
    assert await (await store.get("a")).read() == b"initial"


async def test_concurrent_rename_has_only_one_winner(
    store: ObjectStore, jetstream: JetStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    await store.put("old", b"original")
    other = await object_store(jetstream, "files")
    lookup = store._lookup

    async def rename_first(name: str):
        result = await lookup(name)
        if name == "loser":
            monkeypatch.setattr(store, "_lookup", lookup)
            await other.update_meta("old", ObjectMeta("winner"))
        return result

    monkeypatch.setattr(store, "_lookup", rename_first)
    with pytest.raises(ObjectStoreError):
        await store.update_meta("old", ObjectMeta("loser"))
    with pytest.raises(ObjectNotFoundError):
        await store.get_info("loser")
    await store.put("old", b"replacement")
    assert await (await store.get("winner")).read() == b"original"
