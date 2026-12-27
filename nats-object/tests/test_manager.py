"""Object Store bucket configuration and discovery."""

from datetime import timedelta

import pytest
from nats.jetstream import JetStream
from nats.object import (
    BucketNotFoundError,
    InvalidBucketNameError,
    ObjectStoreConfig,
    create_object_store,
    create_or_update_object_store,
    object_stores,
    update_object_store,
)


async def test_update_missing_bucket(jetstream: JetStream) -> None:
    with pytest.raises(BucketNotFoundError):
        await update_object_store(jetstream, bucket="missing")


async def test_create_or_update_preserves_objects(jetstream: JetStream) -> None:
    store = await create_or_update_object_store(jetstream, ObjectStoreConfig("files", description="first"))
    await store.put("file", b"original")
    before = await store.status()

    updated = await create_or_update_object_store(
        jetstream, bucket="files", description="second", metadata={"owner": "ops"}, ttl=timedelta(seconds=30)
    )
    status = await updated.status()
    assert status.description == "second"
    assert status.metadata["owner"] == "ops"
    assert status.ttl == timedelta(seconds=30)
    assert status.stream_info.config.allow_atomic == before.stream_info.config.allow_atomic
    result = await updated.get("file")
    assert await result.read() == b"original"


async def test_update_preserves_non_atomic_bucket(jetstream: JetStream) -> None:
    await jetstream.create_stream(
        name="OBJ_files",
        subjects=["$O.files.C.>", "$O.files.M.>"],
        storage="memory",
        discard="new",
        allow_rollup_hdrs=True,
        allow_direct=True,
    )
    updated = await update_object_store(jetstream, ObjectStoreConfig("files", description="updated"))
    status = await updated.status()
    assert status.description == "updated"
    assert status.storage == "memory"
    assert not status.stream_info.config.allow_atomic


async def test_manager_config_validation(jetstream: JetStream) -> None:
    with pytest.raises(InvalidBucketNameError):
        await create_or_update_object_store(jetstream, bucket="bad.name")
    with pytest.raises(TypeError, match="either"):
        await update_object_store(jetstream, ObjectStoreConfig("files"), description="extra")


async def test_object_stores_lists_only_bucket_statuses(jetstream: JetStream) -> None:
    await jetstream.create_stream(name="OBJ_unrelated", subjects=["unrelated"])
    await jetstream.create_stream(name="other", subjects=["$O.other.M.>"])
    assert [status async for status in object_stores(jetstream)] == []

    files = await create_object_store(jetstream, bucket="files", description="data", metadata={"owner": "ops"})
    await files.put("file", b"contents")
    await create_object_store(jetstream, bucket="archive", compression=True)
    statuses = {status.bucket: status async for status in object_stores(jetstream)}
    assert set(statuses) == {"files", "archive"}
    assert statuses["files"].description == "data"
    assert statuses["files"].metadata["owner"] == "ops"
    assert statuses["files"].size == (await files.status()).size
    assert statuses["archive"].compressed
