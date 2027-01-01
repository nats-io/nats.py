import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from nats.js import api
from nats.js.object_store import ObjectStore


@pytest.mark.asyncio
async def test_cancelled_upload_purges_only_uncommitted_chunks():
    js = Mock()
    js._nc._nuid.next.return_value = b"new"
    js.publish = AsyncMock(side_effect=[None, asyncio.CancelledError()])
    js.purge_stream = AsyncMock()
    store = ObjectStore("files", "OBJ_files", js)
    store.get_info = AsyncMock(return_value=Mock(nuid="old"))
    meta = api.ObjectMeta(name="report", options=api.ObjectMetaOptions(max_chunk_size=2))

    with pytest.raises(asyncio.CancelledError):
        await store.put("report", b"abcd", meta=meta)

    assert js.publish.await_count == 2
    js.purge_stream.assert_awaited_once_with("OBJ_files", subject="$O.files.C.new")
