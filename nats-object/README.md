# nats-object

NATS Object Store client for Python based on [ADR-20](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-20.md).
Store bytes, text or files in JetStream and watch for changes from Python 3.13 or later.

## Usage

Run a local NATS server with JetStream enabled (`nats-server -js`) before running this example.

```python
import asyncio

import nats.client
import nats.jetstream
import nats.object


async def main() -> None:
    async with await nats.client.connect() as client:
        js = nats.jetstream.new(client)
        store = await nats.object.create_object_store(js, bucket="files")

        info = await store.put("hello.txt", b"hello world")
        print(info.size, info.digest)

        result = await store.get("hello.txt")
        print(await result.read())


asyncio.run(main())
```

For large objects, read chunks as they arrive. The context manager releases the
consumer even when you stop iterating early. Read to the end to verify the digest.

```python
async with await store.get("hello.txt") as result:
    async for chunk in result:
        print(chunk)
```

`update_meta()` changes the object name, description or headers. It preserves
custom metadata and options. New buckets request atomic publishing so a rename
can move the metadata without copying the data. On buckets without this feature,
a rename needs temporary space for a second copy. Both names can be visible
until the original is retired.

```python
await store.update_meta(
    "hello.txt",
    nats.object.ObjectMetaUpdate(name="greeting.txt", description="Welcome message"),
)
```

## Watch a bucket

One subscription delivers both the initial metadata and live changes. Iterate
the watcher directly for the entire feed, or separate the two phases with
`values()` and `updates()`. An empty bucket has no initial values.

```python
async with await store.watch() as watcher:
    async for info in watcher.values():
        print(info.name, info.size, info.deleted)

    await store.put_string("note", "hello")
    async for info in watcher.updates():
        print(info.name, info.modified)
        break
```

Use `updates_only=True` to skip existing values or `include_history=True`
to request all retained revisions. These options are mutually exclusive.
Normal writes replace previous metadata for the same name. Set
`ignore_deletes=True` to skip deletion markers. The context manager stops
the watcher on exit. If delivery is interrupted, start a fresh watch to
resynchronize.

For a finite snapshot, use `await store.list()` or stream entries with
`async for info in store.list_objects()`. Both exclude deleted objects by
default. To inspect a deletion, use `await store.get_info(name, include_deleted=True)`.

## Files and buckets

`put_file(path)` uses the basename by default. Pass `name=` to override it.
`get_file(name, path)` replaces the destination only after verifying the download.
For smaller objects, `get_bytes()` and `get_string()` read the full content into memory.

Bind to a bucket with `await nats.object.object_store(js, bucket)`.
Use `update_object_store()` to replace a bucket configuration or
`create_or_update_object_store()` to create it if missing. Iterate
`object_store_names(js)` for names or `object_stores(js)` for status information.
