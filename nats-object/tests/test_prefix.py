"""Exercise ADR-19 using a mapped API prefix on a local server."""

from pathlib import Path

from nats.client import connect
from nats.jetstream import new
from nats.object import ObjectMeta, create_object_store
from nats.server import run


async def test_custom_prefix(tmp_path: Path) -> None:
    config = tmp_path / "server.conf"
    config.write_text(
        """
        mappings {
            "remote.STREAM.>": "$JS.API.STREAM.>"
            "remote.CONSUMER.>": "$JS.API.CONSUMER.>"
            "remote.$O.>": "$O.>"
            "$O.>": "wrong.>"
        }
        """
    )
    async with await run(port=0, jetstream=True, config_path=str(config), store_dir=str(tmp_path)) as server:
        async with await connect(server.client_url) as client:
            js = new(client, prefix="remote")
            store = await create_object_store(js, bucket="files")
            await store.put("old", b"payload")
            await store.update_meta("old", ObjectMeta("new"))
            assert await store.get_bytes("new") == b"payload"
            assert [info.name async for info in store.list_objects()] == ["new"]
            await store.delete("new")
            assert (await store.status()).stream_info.state.messages == 2
