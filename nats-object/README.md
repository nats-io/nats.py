# nats-object

NATS Object Store client for Python based on [ADR-20](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-20.md).
This version supports listing objects with `list_objects()`. Support for watching changes (`Watch`) is deferred.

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
