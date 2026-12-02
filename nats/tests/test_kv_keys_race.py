from unittest import mock

import pytest

import nats.js.errors
from nats.js.kv import KeyValue


class _StubWatcher:
    def __init__(self, items):
        self._items = list(items)
        self._sub = mock.AsyncMock()
        self._sub.consumer_info = mock.AsyncMock(return_value=None)
        self.stopped = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._items:
            raise StopAsyncIteration
        return self._items.pop(0)

    async def stop(self):
        self.stopped = True


@pytest.mark.asyncio
async def test_kv_keys_empty_bucket_raises_no_keys_error():
    kv = KeyValue(name="TEST", stream="KV_TEST", pre="$KV.TEST.", js=mock.MagicMock(), direct=False)
    watcher = _StubWatcher([None])
    kv.watchall = mock.AsyncMock(return_value=watcher)

    with pytest.raises(nats.js.errors.NoKeysError):
        await kv.keys()
    assert watcher.stopped


@pytest.mark.asyncio
async def test_kv_keys_early_watcher_stop_does_not_raise_no_keys_error():
    kv = KeyValue(name="TEST", stream="KV_TEST", pre="$KV.TEST.", js=mock.MagicMock(), direct=False)
    # Watcher stops before yielding the None end-of-initial-values marker.
    watcher = _StubWatcher([])
    kv.watchall = mock.AsyncMock(return_value=watcher)

    with pytest.raises(nats.js.errors.Error) as exc_info:
        await kv.keys()
    assert not isinstance(exc_info.value, nats.js.errors.NoKeysError)
    assert watcher.stopped
