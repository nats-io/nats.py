"""Object Store watch snapshots, live updates and cleanup."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest
from nats.jetstream import JetStream
from nats.object import ObjectMeta, ObjectStore, ObjectStoreError, create_object_store


@pytest.fixture
async def store(jetstream: JetStream) -> ObjectStore:
    return await create_object_store(jetstream, bucket="files")


async def test_watch_empty_then_live(store: ObjectStore) -> None:
    async with asyncio.timeout(5), await store.watch() as watcher:
        assert watcher.at_eod()
        assert [info async for info in watcher.values()] == []
        await store.put("first", b"data")
        assert (await anext(watcher)).name == "first"
    assert (await store.status()).stream_info.state.consumer_count == 0


@pytest.mark.parametrize("ignore_deletes", [False, True])
async def test_watch_snapshot_ends_at_tombstone(store: ObjectStore, ignore_deletes: bool) -> None:
    await store.put("kept", b"data")
    await store.put("gone", b"data")
    await store.delete("gone")
    async with asyncio.timeout(5), await store.watch(ignore_deletes=ignore_deletes) as watcher:
        assert not watcher.at_eod()
        await store.put("later", b"new")
        values = [(info.name, info.deleted) async for info in watcher.values()]
        assert values == ([("kept", False)] if ignore_deletes else [("kept", False), ("gone", True)])
        assert watcher.at_eod()
        assert (await anext(watcher)).name == "later"


async def test_watch_updates_only(store: ObjectStore) -> None:
    await store.put("previous", b"old")
    async with asyncio.timeout(5), await store.watch(updates_only=True) as watcher:
        assert watcher.at_eod()
        await store.put("new", b"data")
        assert (await anext(watcher)).name == "new"
        await store.delete("new")
        deleted = await anext(watcher)
        assert deleted.name == "new" and deleted.deleted


async def test_watch_ignored_live_delete_keeps_watching(store: ObjectStore) -> None:
    await store.put("old", b"data")
    async with asyncio.timeout(5), await store.watch(ignore_deletes=True) as watcher:
        assert (await anext(watcher)).name == "old"
        await store.delete("old")
        await store.put("new", b"data")
        assert (await anext(watcher)).name == "new"


async def test_watch_updates_skip_snapshot_and_follow_rename(store: ObjectStore) -> None:
    await store.put("previous", b"old")
    async with asyncio.timeout(5), await store.watch() as watcher:
        await store.put("file", b"data")
        updates = watcher.updates()
        assert (await anext(updates)).name == "file"
        await store.update_meta("file", ObjectMeta("renamed", description="updated"))
        changes = [await anext(updates) for _ in range(2)]
        assert {(info.name, info.deleted) for info in changes} == {("file", True), ("renamed", False)}
        renamed = next(info for info in changes if not info.deleted)
        assert renamed.description == "updated"
        # JetStream delivery timestamps round to microseconds. The stream API truncates.
        stored = await store.get_info("renamed")
        assert abs(renamed.modified - stored.modified) <= timedelta(microseconds=1)


@pytest.mark.parametrize("include_history", [False, True])
async def test_watch_history(store: ObjectStore, jetstream: JetStream, include_history: bool) -> None:
    # Normal puts roll up older metadata. Publish two retained revisions directly.
    meta = {"bucket": "files", "name": "a", "nuid": "0" * 22, "size": 0, "chunks": 0}
    for description in ("first", "last"):
        await jetstream.publish("$O.files.M.YQ==", json.dumps(meta | {"description": description}).encode())
    async with asyncio.timeout(5), await store.watch(include_history=include_history) as watcher:
        descriptions = [info.description async for info in watcher.values()]
        assert descriptions == (["first", "last"] if include_history else ["last"])


async def test_watch_rejects_incompatible_options(store: ObjectStore) -> None:
    with pytest.raises(ValueError):
        await store.watch(updates_only=True, include_history=True)
    assert (await store.status()).stream_info.state.consumer_count == 0


async def test_stop_wakes_pending_read(store: ObjectStore) -> None:
    async with asyncio.timeout(5), await store.watch() as watcher:
        pending = asyncio.ensure_future(anext(watcher))
        await asyncio.sleep(0)  # Let the read start before stopping the watcher.
        assert not pending.done()
        await watcher.stop()
        await watcher.stop()
        with pytest.raises(StopAsyncIteration):
            await pending
        assert await anext(watcher, None) is None
    assert (await store.status()).stream_info.state.consumer_count == 0


async def test_watch_same_name_after_snapshot(store: ObjectStore) -> None:
    await store.put("a", b"first")
    async with asyncio.timeout(5), await store.watch() as watcher:
        latest = await store.put("a", b"second")
        # A rollup may have removed the initial value. The new one must
        # still be delivered by updates() and not be mistaken for history.
        async for info in watcher.values():
            assert info.nuid != latest.nuid
        assert (await anext(watcher.updates())).nuid == latest.nuid


async def test_watch_cancelled_read_stops_consumer(store: ObjectStore) -> None:
    watcher = await store.watch()
    pending = asyncio.create_task(anext(watcher))
    await asyncio.sleep(0)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert (await store.status()).stream_info.state.consumer_count == 0
    assert await anext(watcher, None) is None


async def test_watch_link_and_deleted_info(store: ObjectStore) -> None:
    target = await store.put("target", b"data")
    async with asyncio.timeout(5), await store.watch(updates_only=True) as watcher:
        link = await store.add_link("link", target)
        assert (await anext(watcher)).options.link == link.options.link
        await store.delete("link")
        deleted = await store.get_info("link", include_deleted=True)
        assert deleted.deleted
        assert (await anext(watcher)).nuid == deleted.nuid


async def test_watch_lost_consumer_is_not_successful_end_of_data(store: ObjectStore, jetstream: JetStream) -> None:
    async with asyncio.timeout(5), await store.watch(updates_only=True) as watcher:
        await store.put("first", b"data")
        assert (await anext(watcher)).name == "first"
        [name] = [name async for name in jetstream.consumer_names("OBJ_files")]
        await jetstream.delete_consumer("OBJ_files", name)
        with pytest.raises(ObjectStoreError, match="lost its consumer"):
            await anext(watcher)
