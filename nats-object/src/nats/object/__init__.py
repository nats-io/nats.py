"""NATS Object Store client (ADR-20).

Stores arbitrary-sized objects on top of JetStream by sharding their payloads
into chunked messages and recording per-object metadata on a separate, rolled-up
subject. Buckets map onto a single backing stream named ``OBJ_<bucket>``.
"""

from __future__ import annotations

import asyncio
import base64
import builtins
import hashlib
import json
import logging
import re
import secrets
import string
import uuid
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from os import PathLike
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal, Self

from nats.client.errors import MaxPayloadError, NoRespondersError
from nats.jetstream import (
    JetStream,
    Stream,
    StreamConfig,
    StreamInfo,
)
from nats.jetstream.consumer import Consumer, ConsumerConfig, MessageStream
from nats.jetstream.errors import (
    JetStreamError,
    MessageNotFoundError,
    StreamNameAlreadyInUseError,
    StreamNotFoundError,
)
from nats.jetstream.headers import NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL, NATS_BATCH_ID, NATS_BATCH_SEQUENCE
from nats.jetstream.message import Message
from nats.jetstream.stream import Placement
from nats.object.errors import (
    BucketExistsError,
    BucketNotFoundError,
    DigestMismatchError,
    InvalidBucketNameError,
    InvalidObjectNameError,
    LinkError,
    ObjectAlreadyExistsError,
    ObjectNotFoundError,
    ObjectStoreError,
)

logger = logging.getLogger(__name__)


DEFAULT_CHUNK_SIZE = 128 * 1024
"""Default chunk size used by put() when the meta does not override it."""

DIGEST_PREFIX = "SHA-256="
NATS_ROLLUP_HEADER = "Nats-Rollup"
NATS_ROLLUP_SUBJECT = "sub"

EXPECTED_LAST_SUBJECT_SEQUENCE = "Nats-Expected-Last-Subject-Sequence"
_WRONG_SEQUENCE = (10071, 10164)  # Standalone and replicated stream sequence conflicts.

_BUCKET_RE = re.compile(r"[a-zA-Z0-9_-]{1,251}")
_BASE62 = string.ascii_letters + string.digits


def _new_nuid() -> str:
    """Generate a 22-character base62 object ID without depending on the legacy client."""
    return "".join(secrets.choice(_BASE62) for _ in range(22))


def _validate_bucket(bucket: str) -> None:
    if not isinstance(bucket, str) or not _BUCKET_RE.fullmatch(bucket):
        raise InvalidBucketNameError(bucket)


def _validate_object_name(name: str) -> None:
    if not isinstance(name, str) or not name:
        raise InvalidObjectNameError("object name cannot be empty")


def _encode(data: bytes) -> str:
    """ADR-20 subjects and digests use URL-safe Base64 with padding."""
    return base64.urlsafe_b64encode(data).decode("ascii")


def _validate_meta(meta: ObjectMetaUpdate) -> None:
    _validate_object_name(meta.name)
    if meta.description is not None and not isinstance(meta.description, str):
        raise TypeError("description must be a string")
    headers = meta.headers
    if headers is not None and any(
        not isinstance(key, str) or not isinstance(values, list) or not all(isinstance(v, str) for v in values)
        for key, values in headers.items()
    ):
        raise TypeError("object headers must map strings to lists of strings")


@dataclass(slots=True)
class ObjectLink:
    """Link to another bucket or object."""

    bucket: str
    name: str | None = None


@dataclass(slots=True)
class ObjectMetaOptions:
    """Per-object options bundled with :class:`ObjectMeta`."""

    link: ObjectLink | None = None
    max_chunk_size: int | None = None


@dataclass(slots=True)
class ObjectMetaUpdate:
    """Fields that update_meta() may change. None preserves existing optional fields."""

    name: str
    description: str | None = None
    headers: dict[str, list[str]] | None = None


@dataclass(slots=True)
class ObjectMeta(ObjectMetaUpdate):
    """Metadata for put(), including options fixed for the lifetime of this version."""

    metadata: dict[str, str] | None = None
    options: ObjectMetaOptions = field(default_factory=ObjectMetaOptions)


@dataclass(slots=True)
class ObjectInfo:
    """Object metadata as returned by the server.

    The ``modified`` field is filled in from the meta message timestamp at read
    time. It is never persisted as part of the JSON payload.
    """

    bucket: str
    name: str
    nuid: str
    size: int
    chunks: int
    modified: datetime
    digest: str = ""
    deleted: bool = False
    description: str | None = None
    headers: dict[str, list[str]] | None = None
    metadata: dict[str, str] | None = None
    options: ObjectMetaOptions = field(default_factory=ObjectMetaOptions)


@dataclass(slots=True)
class ObjectStoreConfig:
    """Configuration for a new Object Store bucket."""

    bucket: str
    description: str | None = None
    metadata: dict[str, str] | None = None
    ttl: timedelta | None = None
    max_bytes: int | None = None
    storage: Literal["file", "memory"] | None = None
    replicas: int = 1
    placement: Placement | None = None
    compression: bool = False


@dataclass(slots=True)
class ObjectStoreStatus:
    """Run-time status of an Object Store bucket."""

    bucket: str
    description: str
    metadata: dict[str, str]
    ttl: timedelta | None
    storage: str
    replicas: int
    sealed: bool
    size: int
    backing_store: str
    compressed: bool
    stream_info: StreamInfo


def _store_status(bucket: str, info: StreamInfo) -> ObjectStoreStatus:
    return ObjectStoreStatus(
        bucket=bucket,
        description=info.config.description or "",
        metadata=info.config.metadata or {},
        ttl=info.config.max_age,
        storage=info.config.storage or "file",
        replicas=info.config.num_replicas or 1,
        sealed=bool(info.config.sealed),
        size=info.state.bytes,
        backing_store="JetStream",
        compressed=info.config.compression == "s2",
        stream_info=info,
    )


class ObjectWatcher(AsyncIterator[ObjectInfo]):
    """A single ordered feed of initial metadata and subsequent changes.

    Use as an async context manager. Iterate the watcher for both phases,
    or consume them separately with values() and updates().
    """

    def __init__(
        self,
        stream: Stream,
        consumer: Consumer,
        messages: MessageStream,
        *,
        initial_sequence: int,
        ignore_deletes: bool,
    ) -> None:
        self._stream = stream
        self._consumer = consumer
        self._messages = messages
        # Start pulling now so rapid successive rollups can be delivered even
        # before the caller starts iterating.
        self._first: asyncio.Future[Message | None] | None = asyncio.ensure_future(anext(messages, None))
        self._initial_sequence = initial_sequence
        self._ignore_deletes = ignore_deletes
        self._delivered = 0
        self._buffered: ObjectInfo | None = None
        self._stopped = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()

    def at_eod(self) -> bool:
        """Whether the initial metadata has been consumed, including filtered deletes."""
        return self._initial_sequence == 0

    async def values(self) -> AsyncIterator[ObjectInfo]:
        """Yield the remaining initial values, then finish without waiting for changes."""
        while not self.at_eod():
            info = await self._receive()
            if info is not None:
                yield info

    async def updates(self) -> AsyncIterator[ObjectInfo]:
        """Skip any remaining initial values and yield live updates."""
        while not self.at_eod():
            await self._receive()
        async for info in self:
            yield info

    async def __anext__(self) -> ObjectInfo:
        while not self._stopped:
            if self._buffered is not None:
                info, self._buffered = self._buffered, None
                return info
            info = await self._receive()
            if info is not None:
                return info
        raise StopAsyncIteration

    async def _receive(self) -> ObjectInfo | None:
        try:
            async with asyncio.timeout(5 if self._initial_sequence else None):
                if self._first is not None:
                    first, self._first = self._first, None
                    msg = await first
                else:
                    msg = await anext(self._messages, None)
            if self._stopped:
                return None
            if msg is None:
                raise ObjectStoreError("object watcher lost its consumer")
            metadata = msg.metadata
            self._delivered += 1
            if metadata.sequence.consumer != self._delivered:
                raise ObjectStoreError("gap in object watch delivery")
            info = _decode_info(msg.data, metadata.timestamp)
            boundary = self._initial_sequence
            if boundary and (metadata.sequence.stream >= boundary or metadata.num_pending == 0):
                self._initial_sequence = 0
            if self._ignore_deletes and info.deleted:
                return None
            if boundary and metadata.sequence.stream > boundary:
                # Rollup replaced the last initial value before it was delivered.
                # Save the first live change for updates(), even if values() is draining.
                self._buffered = info
                return None
            return info
        except (Exception, asyncio.CancelledError):
            await self.stop()
            raise

    async def stop(self) -> None:
        """End pending reads and release the subscription and server consumer."""
        if self._stopped:
            return
        self._stopped = True
        self._initial_sequence = 0
        self._buffered = None
        try:
            await self._messages.stop()
            if self._first is not None:
                await asyncio.gather(self._first, return_exceptions=True)
                self._first = None
        finally:
            await _delete_consumer(self._stream, self._consumer)

    async def aclose(self) -> None:
        await self.stop()


async def _delete_consumer(stream: Stream, consumer: Consumer) -> None:
    try:
        await stream.delete_consumer(consumer.name)
    except JetStreamError:
        logger.debug("Could not remove temporary consumer %s", consumer.name, exc_info=True)


class ObjectResult(AsyncIterable[bytes]):
    """Streaming result of a :meth:`ObjectStore.get`.

    Iterate once or call :meth:`read` to collect the entire object. Use
    ``async with`` when stopping early to release the consumer promptly.
    """

    __slots__ = ("info", "_source")

    def __init__(self, info: ObjectInfo, source: AsyncGenerator[bytes, None]) -> None:
        self.info = info
        self._source = source

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._source

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._source.aclose()

    async def read(self) -> bytes:
        buf = bytearray()
        async for chunk in self._source:
            buf.extend(chunk)
        return bytes(buf)


class ObjectStore:
    """An Object Store bucket backed by a single JetStream stream."""

    def __init__(self, bucket: str, stream: Stream, js: JetStream) -> None:
        self._bucket = bucket
        self._stream = stream
        self._js = js
        self._chunk_prefix = f"$O.{bucket}.C"
        self._meta_prefix = f"$O.{bucket}.M"

    @property
    def bucket(self) -> str:
        return self._bucket

    def _chunk_subject(self, nuid: str) -> str:
        return f"{self._chunk_prefix}.{nuid}"

    def _meta_subject(self, name: str) -> str:
        return f"{self._meta_prefix}.{_encode(name.encode())}"

    def _publish_subject(self, subject: str) -> str:
        # ADR-19 prefixes external publishes. Stream filters and lookups
        # always refer to the subjects as stored in the target account.
        prefix = self._js.api_prefix
        return subject if prefix == "$JS.API" else f"{prefix}.{subject}"

    async def put(self, meta: ObjectMeta | str, data: bytes | AsyncIterable[bytes] | None = None) -> ObjectInfo:
        """Store bytes or an asynchronous stream of byte strings under a name."""
        if isinstance(meta, str):
            meta = ObjectMeta(name=meta)
        _validate_meta(meta)
        if meta.metadata is not None and any(
            not isinstance(k, str) or not isinstance(v, str) for k, v in meta.metadata.items()
        ):
            raise TypeError("metadata must map strings to strings")
        if meta.options.link is not None:
            raise LinkError("use add_link or add_bucket_link to create links")
        chunk_size = meta.options.max_chunk_size
        if chunk_size is not None and (type(chunk_size) is not int or not 0 <= chunk_size < 2**32):
            raise ValueError("max_chunk_size must be an unsigned 32-bit integer")
        chunk_size = chunk_size or DEFAULT_CHUNK_SIZE
        previous, revision = await self._lookup(meta.name)
        info = ObjectInfo(
            bucket=self._bucket,
            name=meta.name,
            nuid=_new_nuid(),
            size=0,
            chunks=0,
            modified=datetime.now(UTC),
            description=meta.description,
            headers=meta.headers,
            metadata=meta.metadata,
            options=replace(meta.options, max_chunk_size=chunk_size),
        )
        await self._write(info, _rechunk(data, chunk_size), revision)
        if previous is not None and not previous.deleted and previous.chunks:
            await self._purge(previous.nuid)
        return info

    async def _write(self, info: ObjectInfo, chunks: AsyncGenerator[bytes, None], revision: int) -> int:
        """Stage chunks under a fresh ID and commit them by rolling up the metadata."""
        digest = hashlib.sha256()
        subject = self._publish_subject(self._chunk_subject(info.nuid))
        try:
            async with aclosing(chunks):
                async for chunk in chunks:
                    info.chunks += 1
                    info.size += len(chunk)
                    digest.update(chunk)
                    await self._js.publish(subject, chunk)
        except (Exception, asyncio.CancelledError):
            if info.chunks:
                await self._purge(info.nuid)
            raise

        info.digest = DIGEST_PREFIX + _encode(digest.digest())
        info.modified = datetime.now(UTC)
        try:
            return await self._publish_meta(info, revision)
        except (JetStreamError, _RevisionConflict, MaxPayloadError, NoRespondersError):
            # Clean up only definite rejections. A timeout or cancellation can
            # lose the acknowledgement after the new metadata has gone live.
            if info.chunks:
                await self._purge(info.nuid)
            raise

    async def _purge(self, nuid: str) -> None:
        try:
            await self._stream.purge(filter=self._chunk_subject(nuid))
        except Exception:
            logger.warning("Failed to purge superseded chunks for %s in %s", nuid, self._bucket, exc_info=True)

    async def get_bytes(self, name: str) -> bytes:
        """Read and verify the entire object in memory."""
        async with await self.get(name) as result:
            return await result.read()

    async def get_string(self, name: str, *, encoding: str = "utf-8") -> str:
        """Read and decode a text object."""
        return (await self.get_bytes(name)).decode(encoding)

    async def put_string(self, name: str, data: str, *, encoding: str = "utf-8") -> ObjectInfo:
        """Encode and store text."""
        return await self.put(name, data.encode(encoding))

    async def put_file(self, path: str | PathLike[str], *, name: str | None = None) -> ObjectInfo:
        """Stream a file into the bucket, using its basename unless a name is supplied."""
        path = Path(path)
        source = await asyncio.to_thread(lambda: path.open("rb"))

        async def chunks() -> AsyncIterator[bytes]:
            while chunk := await asyncio.to_thread(source.read, DEFAULT_CHUNK_SIZE):
                yield chunk

        try:
            return await self.put(path.name if name is None else name, chunks())
        finally:
            await asyncio.to_thread(source.close)

    async def get_file(self, name: str, path: str | PathLike[str]) -> None:
        """Stream an object to disk, replacing the destination only after verification."""
        target = Path(path)
        async with await self.get(name) as result:
            # Cancellation cannot interrupt a worker thread. Keep the handle for cleanup
            # even if the caller cancels while the temporary file is being created.
            opening = asyncio.create_task(asyncio.to_thread(NamedTemporaryFile, dir=target.parent, delete=False))
            try:
                temporary = await asyncio.shield(opening)
                async for chunk in result:
                    await asyncio.to_thread(temporary.write, chunk)
                await asyncio.to_thread(temporary.close)
                await asyncio.to_thread(Path(temporary.name).replace, target)
            except BaseException:
                temporary = await opening
                try:
                    await asyncio.to_thread(temporary.close)
                finally:
                    await asyncio.to_thread(Path(temporary.name).unlink, missing_ok=True)
                raise

    async def get(self, name: str) -> ObjectResult:
        """Retrieve an object, following named links across buckets."""
        store = self
        visited: set[tuple[str, str]] = set()
        while True:
            key = (store.bucket, name)
            if key in visited:
                raise LinkError("circular object link")
            visited.add(key)
            info = await store.get_info(name)
            link = info.options.link
            if link is None:
                return ObjectResult(info, store._read_chunks(info))
            if not link.name:
                raise LinkError("a bucket link has no object data")
            if link.bucket != store.bucket:
                store = await object_store(self._js, link.bucket)
            name = link.name

    async def _read_chunks(self, info: ObjectInfo) -> AsyncGenerator[bytes, None]:
        digest = hashlib.sha256()
        size = 0

        def verify() -> None:
            if size != info.size:
                raise ObjectStoreError(f"expected {info.size} bytes for {info.name}, received {size}")
            if info.digest and info.digest != DIGEST_PREFIX + _encode(digest.digest()):
                raise DigestMismatchError(f"digest mismatch for {info.name}")

        if not info.chunks:
            verify()
            return

        async with aclosing(self._chunk_messages(info)) as messages:
            received = 0
            async for msg in messages:
                size += len(msg.data)
                digest.update(msg.data)
                received += 1
                if received == info.chunks:
                    verify()
                yield msg.data

    async def _chunk_messages(self, info: ObjectInfo) -> AsyncGenerator[Message, None]:
        """Stream chunks through one ephemeral consumer with bounded prefetch."""
        config = ConsumerConfig(
            name=_new_nuid(),
            filter_subject=self._chunk_subject(info.nuid),
            ack_policy="none",
            inactive_threshold=timedelta(minutes=5),
            mem_storage=True,
            num_replicas=1,
        )
        consumer = await self._stream.create_consumer(config)
        try:
            pending = consumer.info.num_pending
            if info.chunks != pending:
                raise ObjectStoreError(f"expected {info.chunks} chunks, found {pending}")
            messages = await consumer.messages(max_messages=min(pending, 16))
            try:
                for sequence in range(1, pending + 1):
                    async with asyncio.timeout(5):
                        msg = await anext(messages, None)
                    if msg is None or msg.metadata.sequence.consumer != sequence:
                        raise ObjectStoreError("incomplete object store snapshot")
                    yield msg
            finally:
                await messages.stop()
        finally:
            await _delete_consumer(self._stream, consumer)

    async def get_info(self, name: str, *, include_deleted: bool = False) -> ObjectInfo:
        """Return object or link metadata, optionally including tombstones."""
        info, _ = await self._lookup(name)
        if info is None or (info.deleted and not include_deleted):
            raise ObjectNotFoundError(name)
        return info

    async def _lookup(self, name: str) -> tuple[ObjectInfo | None, int]:
        """Read metadata and its stream sequence together for conditional updates."""
        _validate_object_name(name)
        try:
            msg = await self._stream.get_last_message_for_subject(self._meta_subject(name))
        except MessageNotFoundError:
            return None, 0
        info = _decode_info(msg.data, msg.time)
        if info.name != name or info.bucket != self._bucket:
            raise ObjectStoreError("object metadata does not match its subject")
        return info, msg.sequence

    async def update_meta(self, name: str, meta: ObjectMetaUpdate) -> ObjectInfo:
        """Change a name, description or headers, preserving metadata and options (ADR-20).

        Renames use atomic metadata updates when enabled on the stream.
        On other streams, both names can briefly exist and space for a
        second copy is required until the old version is retired.
        """
        _validate_meta(meta)
        info, revision = await self._lookup(name)
        if info is None or info.deleted:
            raise ObjectNotFoundError(name)
        updated = replace(
            info,
            name=meta.name,
            modified=datetime.now(UTC),
            description=meta.description if meta.description is not None else info.description,
            headers=meta.headers if meta.headers is not None else info.headers,
        )
        if name == meta.name:
            await self._publish_meta(updated, revision)
            return updated

        existing, destination = await self._lookup(meta.name)
        if existing is not None and not existing.deleted:
            raise ObjectAlreadyExistsError(meta.name)

        if self._stream.info and self._stream.info.config.allow_atomic:
            await self._rename_atomic(info, revision, updated, destination)
            return updated

        # Two live names must never share chunks. A concurrent put or delete
        # on either name would otherwise purge data still owned by the other.
        updated.nuid = _new_nuid()
        try:
            if info.chunks:
                updated.size = updated.chunks = 0
                written = await self._write(updated, self._read_chunks(info), destination)
            else:
                written = await self._publish_meta(updated, destination)
        except _RevisionConflict as exc:
            raise ObjectAlreadyExistsError(meta.name) from exc

        try:
            await self._delete(info, revision)
        except (_RevisionConflict, JetStreamError, MaxPayloadError, NoRespondersError):
            # Roll back only our own revision. Never erase another writer's changes.
            try:
                await self._delete(updated, written)
            except _RevisionConflict:
                pass
            except Exception:
                logger.warning("Could not roll back rename to %s", updated.name, exc_info=True)
            raise
        return updated

    async def _rename_atomic(self, info: ObjectInfo, revision: int, updated: ObjectInfo, destination: int) -> None:
        """Commit both metadata rollups together, retaining the original chunk subject (ADR-50)."""
        batch = uuid.uuid4().hex
        # A writer reusing the old name may purge the tombstone's ID.
        tombstone = _tombstone(info, nuid=_new_nuid())
        response = await self._js.client.request(
            self._publish_subject(self._meta_subject(info.name)),
            _encode_info_payload(tombstone),
            headers={**_meta_headers(revision), NATS_BATCH_ID: batch, NATS_BATCH_SEQUENCE: "1"},
            timeout=5.0,
        )
        # The server acknowledges the start of a batch with an empty reply.
        if response.data:
            error = json.loads(response.data).get("error", {})
            raise JetStreamError(
                error.get("description", "unexpected batch response"),
                code=error.get("code"),
                error_code=error.get("err_code"),
            )
        try:
            ack = await self._js.publish(
                self._publish_subject(self._meta_subject(updated.name)),
                _encode_info_payload(updated),
                headers={
                    **_meta_headers(destination),
                    NATS_BATCH_ID: batch,
                    NATS_BATCH_SEQUENCE: "2",
                    NATS_BATCH_COMMIT: NATS_BATCH_COMMIT_FINAL,
                },
            )
        except JetStreamError as exc:
            if exc.error_code not in _WRONG_SEQUENCE:
                raise
            existing, _ = await self._lookup(updated.name)
            if existing is not None and not existing.deleted:
                raise ObjectAlreadyExistsError(updated.name) from exc
            raise _RevisionConflict(f"object {info.name} changed during rename") from exc
        if ack.batch_id != batch or ack.batch_size != 2:
            raise ObjectStoreError("unexpected rename acknowledgement")

    async def delete(self, name: str) -> None:
        """Soft-delete an object and purge its chunks."""
        info, revision = await self._lookup(name)
        if info is None:
            raise ObjectNotFoundError(name)
        if not info.deleted:
            await self._delete(info, revision)

    async def _delete(self, info: ObjectInfo, revision: int) -> None:
        await self._publish_meta(_tombstone(info, nuid=info.nuid), revision)
        if info.chunks:
            await self._purge(info.nuid)

    async def seal(self) -> None:
        """Seal the backing stream so no further changes can be made to the bucket."""
        info = await self._stream.get_info()
        config_dict = info.config.to_request()
        config_dict["sealed"] = True
        await self._js.update_stream(**config_dict)

    async def status(self) -> ObjectStoreStatus:
        """Return :class:`ObjectStoreStatus` describing the backing stream."""
        info = await self._stream.get_info()
        return _store_status(self._bucket, info)

    async def watch(
        self,
        *,
        include_history: bool = False,
        ignore_deletes: bool = False,
        updates_only: bool = False,
    ) -> ObjectWatcher:
        """Watch object metadata, including links and deletions.

        By default the watcher yields the latest value for each name, then live
        changes. History includes only retained revisions. Normal writes roll up
        older metadata. Use updates_only to start with new changes instead.
        """
        if updates_only and include_history:
            raise ValueError("include_history and updates_only are mutually exclusive")

        subject = f"{self._meta_prefix}.>"
        boundary = 0
        if not updates_only:
            try:
                boundary = (await self._stream.get_last_message_for_subject(subject)).sequence
            except MessageNotFoundError:
                pass
        config = ConsumerConfig(
            name=_new_nuid(),
            filter_subject=subject,
            deliver_policy="new" if updates_only else "all" if include_history else "last_per_subject",
            ack_policy="none",
            inactive_threshold=timedelta(minutes=5),
            mem_storage=True,
            num_replicas=1,
        )
        consumer = await self._stream.create_consumer(config)
        try:
            messages = await consumer.messages(max_messages=32)
        except (Exception, asyncio.CancelledError):
            await _delete_consumer(self._stream, consumer)
            raise
        return ObjectWatcher(
            self._stream,
            consumer,
            messages,
            initial_sequence=boundary if consumer.info.num_pending else 0,
            ignore_deletes=ignore_deletes,
        )

    async def list_objects(self, *, include_deleted: bool = False) -> AsyncIterator[ObjectInfo]:
        """Yield the current objects, optionally including tombstones."""
        async with await self.watch(ignore_deletes=not include_deleted) as watcher:
            async for info in watcher.values():
                yield info

    async def list(self, *, include_deleted: bool = False) -> builtins.list[ObjectInfo]:
        """Collect the current objects into a list. Use list_objects() to stream them."""
        return [info async for info in self.list_objects(include_deleted=include_deleted)]

    async def add_link(self, name: str, target: ObjectInfo) -> ObjectInfo:
        """Create an object that links to another object."""
        _validate_object_name(name)
        _validate_bucket(target.bucket)
        _validate_object_name(target.name)
        if target.bucket == self._bucket and target.name == name:
            raise LinkError("cannot link an object to itself")
        if target.options.link is not None:
            raise LinkError("cannot link to a link")
        if target.deleted:
            raise LinkError("cannot link to a deleted object")
        return await self._add_link(name, ObjectLink(bucket=target.bucket, name=target.name))

    async def add_bucket_link(self, name: str, target: ObjectStore) -> ObjectInfo:
        """Create an object that links to another bucket."""
        _validate_object_name(name)
        return await self._add_link(name, ObjectLink(bucket=target.bucket))

    async def _add_link(self, name: str, link: ObjectLink) -> ObjectInfo:
        existing, revision = await self._lookup(name)
        if existing is not None and not existing.deleted and existing.options.link is None:
            raise ObjectAlreadyExistsError(name)

        info = ObjectInfo(
            bucket=self._bucket,
            name=name,
            nuid=_new_nuid(),
            size=0,
            chunks=0,
            modified=datetime.now(UTC),
            options=ObjectMetaOptions(link=link),
        )
        try:
            await self._publish_meta(info, revision)
        except _RevisionConflict as exc:
            raise ObjectAlreadyExistsError(name) from exc
        return info

    async def _publish_meta(self, info: ObjectInfo, revision: int) -> int:
        try:
            ack = await self._js.publish(
                self._publish_subject(self._meta_subject(info.name)),
                _encode_info_payload(info),
                headers=_meta_headers(revision),
            )
        except JetStreamError as exc:
            if exc.error_code in _WRONG_SEQUENCE:
                raise _RevisionConflict(f"object {info.name} changed during update") from exc
            raise
        if ack.sequence is None:
            raise ObjectStoreError("missing sequence in metadata acknowledgement")
        return ack.sequence


def _meta_headers(revision: int) -> dict[str, str]:
    return {NATS_ROLLUP_HEADER: NATS_ROLLUP_SUBJECT, EXPECTED_LAST_SUBJECT_SEQUENCE: str(revision)}


def _tombstone(info: ObjectInfo, *, nuid: str) -> ObjectInfo:
    return ObjectInfo(
        bucket=info.bucket, name=info.name, nuid=nuid, size=0, chunks=0, modified=datetime.now(UTC), deleted=True
    )


class _RevisionConflict(ObjectStoreError):
    """The metadata changed between reading it and publishing a replacement."""


async def _rechunk(data: bytes | AsyncIterable[bytes] | None, chunk_size: int) -> AsyncGenerator[bytes, None]:
    """Split input without buffering a second copy of arbitrarily large pieces."""
    if data is None:
        return
    if isinstance(data, bytes):
        for i in range(0, len(data), chunk_size):
            yield data[i : i + chunk_size]
        return

    buffer = bytearray()
    async for piece in data:
        view = memoryview(piece)
        while view:
            take = min(chunk_size - len(buffer), len(view))
            buffer.extend(view[:take])
            view = view[take:]
            if len(buffer) == chunk_size:
                yield bytes(buffer)
                buffer.clear()
    if buffer:
        yield bytes(buffer)


def _encode_info_payload(info: ObjectInfo) -> bytes:
    payload: dict[str, object] = {
        "name": info.name,
        "bucket": info.bucket,
        "nuid": info.nuid,
        "size": info.size,
        "chunks": info.chunks,
    }
    if info.digest:
        payload["digest"] = info.digest
    if info.deleted:
        payload["deleted"] = True
    if info.description is not None:
        payload["description"] = info.description
    if info.headers:
        payload["headers"] = info.headers
    if info.metadata:
        payload["metadata"] = info.metadata

    options_payload: dict[str, object] = {}
    if info.options.link is not None:
        link_payload: dict[str, object] = {"bucket": info.options.link.bucket}
        if info.options.link.name:
            link_payload["name"] = info.options.link.name
        options_payload["link"] = link_payload
    if info.options.max_chunk_size is not None:
        options_payload["max_chunk_size"] = info.options.max_chunk_size
    if options_payload:
        payload["options"] = options_payload

    return json.dumps(payload).encode("utf-8")


def _decode_info(payload: bytes, modified: datetime) -> ObjectInfo:
    data = json.loads(payload)

    # A chunk ID becomes part of a consumer or purge filter. Never interpret
    # malformed metadata as a wildcard or a multi-token subject.
    nuid = data.get("nuid")
    if not isinstance(nuid, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", nuid):
        raise ObjectStoreError("invalid object ID")
    for key in ("size", "chunks"):
        value = data.get(key, 0)
        if type(value) is not int or value < 0:
            raise ObjectStoreError(f"invalid object {key}")

    options_data = data.get("options") or {}
    link_data = options_data.get("link")
    link = ObjectLink(bucket=link_data["bucket"], name=link_data.get("name")) if link_data else None
    options = ObjectMetaOptions(link=link, max_chunk_size=options_data.get("max_chunk_size"))

    return ObjectInfo(
        bucket=data["bucket"],
        name=data["name"],
        nuid=nuid,
        size=data.get("size", 0),
        chunks=data.get("chunks", 0),
        modified=modified,
        digest=data.get("digest", ""),
        deleted=data.get("deleted", False),
        description=data.get("description"),
        headers=data.get("headers"),
        metadata=data.get("metadata"),
        options=options,
    )


def _config_to_stream_config(config: ObjectStoreConfig, current: StreamConfig | None = None) -> StreamConfig:
    # Preserve stream settings outside ObjectStoreConfig, including atomic support on existing buckets.
    if current is None:
        current = StreamConfig(
            name=f"OBJ_{config.bucket}",
            subjects=[f"$O.{config.bucket}.C.>", f"$O.{config.bucket}.M.>"],
            discard="new",
            allow_rollup_hdrs=True,
            allow_direct=True,
            allow_atomic=True,
        )
    window = current.duplicate_window
    if config.ttl and window and window > config.ttl:
        window = config.ttl
    return replace(
        current,
        description=config.description,
        max_age=config.ttl,
        duplicate_window=window,
        max_bytes=config.max_bytes,
        storage=config.storage or current.storage,
        num_replicas=config.replicas,
        placement=config.placement,
        compression="s2" if config.compression else None,
        metadata=config.metadata,
    )


def _store_config(config: ObjectStoreConfig | None, kwargs: dict[str, object]) -> ObjectStoreConfig:
    if config is None:
        config = ObjectStoreConfig(**kwargs)  # type: ignore[arg-type]
    elif kwargs:
        raise TypeError("pass either ObjectStoreConfig or keyword arguments")
    _validate_bucket(config.bucket)
    return config


async def create_object_store(
    js: JetStream,
    config: ObjectStoreConfig | None = None,
    /,
    **kwargs: object,
) -> ObjectStore:
    """Create a new Object Store bucket and return an :class:`ObjectStore` bound to it."""
    config = _store_config(config, kwargs)
    stream_config = _config_to_stream_config(config)
    try:
        stream = await js.create_stream(stream_config)
    except StreamNameAlreadyInUseError as e:
        raise BucketExistsError(config.bucket) from e

    return ObjectStore(config.bucket, stream, js)


async def update_object_store(
    js: JetStream,
    config: ObjectStoreConfig | None = None,
    /,
    **kwargs: object,
) -> ObjectStore:
    """Replace an existing bucket's configuration, retaining its storage type when omitted."""
    config = _store_config(config, kwargs)
    name = f"OBJ_{config.bucket}"
    try:
        current = await js.get_stream_info(name)
        stream_config = _config_to_stream_config(config, current.config)
        updated = await js.update_stream(**stream_config.to_request())
    except StreamNotFoundError as e:
        raise BucketNotFoundError(config.bucket) from e
    return ObjectStore(config.bucket, Stream(js, name, updated), js)


async def create_or_update_object_store(
    js: JetStream,
    config: ObjectStoreConfig | None = None,
    /,
    **kwargs: object,
) -> ObjectStore:
    """Update the bucket's configuration or create it if it does not exist."""
    try:
        return await update_object_store(js, config, **kwargs)
    except BucketNotFoundError:
        return await create_object_store(js, config, **kwargs)


async def object_store(js: JetStream, bucket: str) -> ObjectStore:
    """Bind to an existing Object Store bucket."""
    _validate_bucket(bucket)
    try:
        stream = await js.get_stream(f"OBJ_{bucket}")
    except StreamNotFoundError as e:
        raise BucketNotFoundError(bucket) from e
    return ObjectStore(bucket, stream, js)


async def delete_object_store(js: JetStream, bucket: str) -> None:
    """Delete the backing stream for an Object Store bucket."""
    _validate_bucket(bucket)
    try:
        await js.delete_stream(f"OBJ_{bucket}")
    except StreamNotFoundError as e:
        raise BucketNotFoundError(bucket) from e


async def object_store_names(js: JetStream) -> AsyncIterator[str]:
    """Yield every Object Store bucket name found on the server."""
    async for stream_name in js.stream_names(subject="$O.*.M.>"):
        if stream_name.startswith("OBJ_"):
            yield stream_name[4:]


async def object_stores(js: JetStream) -> AsyncIterator[ObjectStoreStatus]:
    """Yield the status of each Object Store bucket."""
    async for info in js.list_streams(subject="$O.*.M.>"):
        name = info.config.name
        if name and name.startswith("OBJ_"):
            yield _store_status(name[4:], info)


__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "ObjectLink",
    "ObjectMeta",
    "ObjectMetaUpdate",
    "ObjectMetaOptions",
    "ObjectInfo",
    "ObjectResult",
    "ObjectWatcher",
    "ObjectStore",
    "ObjectStoreConfig",
    "ObjectStoreStatus",
    "create_object_store",
    "update_object_store",
    "create_or_update_object_store",
    "object_store",
    "delete_object_store",
    "object_store_names",
    "object_stores",
    "ObjectStoreError",
    "InvalidBucketNameError",
    "InvalidObjectNameError",
    "BucketExistsError",
    "BucketNotFoundError",
    "ObjectNotFoundError",
    "ObjectAlreadyExistsError",
    "DigestMismatchError",
    "LinkError",
]
