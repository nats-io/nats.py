"""JetStream package."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, AsyncIterator, overload

from nats.client.errors import NoRespondersError
from nats.client.message import Headers
from nats.client.protocol.message import parse_headers
from nats.jetstream import api
from nats.jetstream.consumer import Consumer, ConsumerInfo, ConsumerReset, OrderedConsumerConfig
from nats.jetstream.errors import (
    ConsumerDeletedError,
    ConsumerInvalidResetError,
    ConsumerNotFoundError,
    ErrorCode,
    JetStreamError,
    JetStreamNotEnabledError,
    JetStreamNotEnabledForAccountError,
    MaximumConsumersLimitError,
    MessageNotFoundError,
    OrderedConsumerClosedError,
    OrderedConsumerResetError,
    StreamNameAlreadyInUseError,
    StreamNotFoundError,
)
from nats.jetstream.stream import (
    ClusterInfo,
    ExternalStreamSource,
    PeerInfo,
    Placement,
    Republish,
    Stream,
    StreamAlternate,
    StreamConfig,
    StreamConsumerLimits,
    StreamConsumerSource,
    StreamInfo,
    StreamMessage,
    StreamSource,
    StreamSourceInfo,
    StreamState,
    SubjectTransform,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nats.client import Client


@dataclass
class APIStats:
    """JetStream API statistics."""

    total: int
    errors: int
    level: str | None = None
    """The API level."""

    @classmethod
    def from_response(cls, data: api.ApiStats, *, strict: bool = False) -> APIStats:
        total = data.pop("total")
        errors = data.pop("errors")
        level = data.pop("level", None)

        # Check for unconsumed fields
        if strict and data:
            raise ValueError(f"APIStats.from_response() has unconsumed fields: {list(data.keys())}")

        return cls(
            total=total,
            errors=errors,
            level=level,
        )


@dataclass
class AccountLimits:
    """JetStream account limits."""

    max_memory: int
    max_storage: int
    max_streams: int
    max_consumers: int
    max_ack_pending: int
    memory_max_stream_bytes: int
    storage_max_stream_bytes: int
    max_bytes_required: bool

    @classmethod
    def from_response(cls, data: api.AccountLimits, *, strict: bool = False) -> AccountLimits:
        max_memory = data.pop("max_memory")
        max_storage = data.pop("max_storage")
        max_streams = data.pop("max_streams")
        max_consumers = data.pop("max_consumers")
        max_ack_pending = data.pop("max_ack_pending")
        memory_max_stream_bytes = data.pop("memory_max_stream_bytes")
        storage_max_stream_bytes = data.pop("storage_max_stream_bytes")
        max_bytes_required = data.pop("max_bytes_required")

        # Check for unconsumed fields
        if strict and data:
            raise ValueError(f"AccountLimits.from_response() has unconsumed fields: {list(data.keys())}")

        return cls(
            max_memory=max_memory,
            max_storage=max_storage,
            max_streams=max_streams,
            max_consumers=max_consumers,
            max_ack_pending=max_ack_pending,
            memory_max_stream_bytes=memory_max_stream_bytes,
            storage_max_stream_bytes=storage_max_stream_bytes,
            max_bytes_required=max_bytes_required,
        )


@dataclass
class Tier:
    """JetStream account tier."""

    memory: int
    storage: int
    streams: int
    consumers: int
    limits: AccountLimits

    @classmethod
    def from_response(cls, data: api.Tier, *, strict: bool = False) -> Tier:
        memory = data.pop("memory")
        storage = data.pop("storage")
        streams = data.pop("streams")
        consumers = data.pop("consumers")
        limits = AccountLimits.from_response(data.pop("limits"), strict=strict)

        # Check for unconsumed fields
        if strict and data:
            raise ValueError(f"Tier.from_response() has unconsumed fields: {list(data.keys())}")

        return cls(
            memory=memory,
            storage=storage,
            streams=streams,
            consumers=consumers,
            limits=limits,
        )


@dataclass
class AccountInfo:
    """JetStream account information."""

    memory: int
    storage: int
    streams: int
    consumers: int
    limits: AccountLimits
    api: APIStats
    domain: str | None
    tiers: dict[str, Tier] | None
    reserved_memory: int | None = None
    """Reserved memory for the account."""
    reserved_storage: int | None = None
    """Reserved storage for the account."""

    @classmethod
    def from_response(cls, data: api.AccountInfo, *, strict: bool = False) -> AccountInfo:
        memory = data.pop("memory")
        storage = data.pop("storage")
        streams = data.pop("streams")
        consumers = data.pop("consumers")
        limits = AccountLimits.from_response(data.pop("limits"), strict=strict)
        api_stats = APIStats.from_response(data.pop("api"), strict=strict)
        domain = data.pop("domain", None)

        tiers = None
        tiers_data = data.pop("tiers", None)
        if tiers_data:
            tiers = {k: Tier.from_response(v, strict=strict) for k, v in tiers_data.items()}

        reserved_memory = data.pop("reserved_memory", None)
        reserved_storage = data.pop("reserved_storage", None)

        # Pop response envelope fields that aren't part of AccountInfo
        data.pop("type", None)  # Response type discriminator

        # Check for unconsumed fields
        if strict and data:
            raise ValueError(f"AccountInfo.from_response() has unconsumed fields: {list(data.keys())}")

        return cls(
            memory=memory,
            storage=storage,
            streams=streams,
            consumers=consumers,
            limits=limits,
            api=api_stats,
            domain=domain,
            tiers=tiers,
            reserved_memory=reserved_memory,
            reserved_storage=reserved_storage,
        )


@dataclass
class PublishAck:
    """Acknowledgement of a published message."""

    stream: str
    sequence: int | None = None
    domain: str | None = None
    duplicate: bool = False
    value: str | None = None
    """Current value of the counter on counter-enabled streams (ADR-49). String to preserve precision beyond uint64."""
    batch_id: str | None = None
    """Set on the final ack of an atomic batch publish (ADR-50): id of the committed batch."""
    batch_size: int | None = None
    """Set on the final ack of an atomic batch publish (ADR-50): number of messages persisted in the committed batch."""

    @classmethod
    def from_response(cls, data: api.PublishAck, *, strict: bool = False) -> PublishAck:
        stream = data.pop("stream")
        sequence = data.pop("seq", None)
        domain = data.pop("domain", None)
        duplicate = data.pop("duplicate", False)
        value = data.pop("val", None)
        batch_id = data.pop("batch", None)
        batch_size = data.pop("count", None)

        # Check for unconsumed fields
        if strict and data:
            raise ValueError(f"PublishAck.from_response() has unconsumed fields: {list(data.keys())}")

        return cls(
            stream=stream,
            sequence=sequence,
            domain=domain,
            duplicate=duplicate,
            value=value,
            batch_id=batch_id,
            batch_size=batch_size,
        )


class JetStream:
    """JetStream context."""

    def __init__(
        self, client: Client, prefix: str = "$JS.API", domain: str | None = None, strict: bool = False
    ) -> None:
        """Initialize JetStream client.

        Args:
            client: NATS client
            prefix: API prefix
            domain: JetStream domain
            strict: Enable strict mode for from_response methods
        """
        self._client = client
        if domain:
            prefix = f"$JS.{domain}.API"
        self._prefix = prefix
        self._strict = strict
        self._api = api.Client(client, prefix)

    @property
    def client(self) -> Client:
        """Get the underlying NATS client."""
        return self._client

    @property
    def api_prefix(self) -> str:
        """Get the API prefix."""
        return self._prefix

    @property
    def strict(self) -> bool:
        """Get the strict mode flag."""
        return self._strict

    async def publish(
        self,
        subject: str,
        payload: bytes,
        *,
        headers: Mapping[str, str | list[str]] | None = None,
        retry_attempts: int = 2,
        retry_wait: float = 0.25,
        timeout: float = 5.0,
    ) -> PublishAck:
        """Publish a message to JetStream.

        Automatically retries publish attempts when receiving a 'no responders' error,
        which typically indicates that JetStream is temporarily unavailable (e.g., during
        cluster leadership transitions). Uses a fixed backoff wait time between retry attempts.

        Args:
            subject: Subject to publish to
            payload: Message payload
            headers: Optional message headers
            retry_attempts: Number of retry attempts for no responders errors (default: 2)
            retry_wait: Fixed wait time between retries in seconds (default: 0.25)
            timeout: Total timeout for the entire publish operation in seconds, including
                    all retry attempts and backoff delays (default: 5.0)

        Returns:
            Acknowledgement of the published message

        Raises:
            NoRespondersError: If no responders are available after all retry attempts
            TimeoutError: If the total timeout is exceeded
            StatusError: For other status errors from the server
        """
        import asyncio

        # Track overall deadline
        start_time = asyncio.get_event_loop().time()
        deadline = start_time + timeout

        # Try initial attempt + retry_attempts (e.g., retry_attempts=2 means 3 total tries)
        for attempt in range(retry_attempts + 1):
            try:
                # Calculate remaining time for this attempt
                remaining_time = deadline - asyncio.get_event_loop().time()

                if remaining_time <= 0:
                    # Total timeout exceeded
                    raise asyncio.TimeoutError("Publish operation exceeded total timeout")

                # Use remaining time for this request attempt
                response = await self._client.request(
                    subject,
                    payload,
                    headers=headers,
                    timeout=remaining_time,
                )

                data = json.loads(response.data)
                if api.client.is_error_response(data):
                    raise api.client._error_from_response(data["error"])
                publish_ack = PublishAck.from_response(data, strict=self._strict)
                return publish_ack

            except NoRespondersError:
                # Check if this was the last attempt
                if attempt >= retry_attempts:
                    # Exhausted all retries, re-raise the error
                    raise

                # Check if we have time left for backoff and another attempt
                remaining_time = deadline - asyncio.get_event_loop().time()
                if remaining_time <= retry_wait:
                    # Not enough time for backoff, raise timeout
                    raise asyncio.TimeoutError("Publish operation exceeded total timeout before retry")

                # Wait before retrying with fixed backoff
                await asyncio.sleep(retry_wait)

    async def stream_names(self, subject: str | None = None) -> AsyncIterator[str]:
        """Get an async iterator over all stream names.

        Args:
            subject: Optional subject filter to match streams against

        Yields:
            Stream names one at a time.
        """
        offset = 0
        total = None
        while True:
            response = await self._api.stream_names(offset=offset, subject=subject)
            streams = response.get("streams", [])
            if streams is None:
                streams = []

            for name in streams:
                yield name

            # Update total if not set
            if total is None:
                total = response["total"]

            # Check if we've reached the end
            if not streams or offset + len(streams) >= total:
                break

            # Increment offset by the number of streams we received
            offset += len(streams)

    async def list_streams(self, subject: str | None = None) -> AsyncIterator[StreamInfo]:
        """Get an async iterator over all streams.

        Args:
            subject: Optional subject filter to match streams against

        Yields:
            StreamInfo objects one at a time.
        """
        offset = 0
        total = None
        while True:
            request = {"offset": offset}
            if subject is not None:
                request["subject"] = subject
            response = await self._api.stream_list(**request)
            streams = response.get("streams", [])
            if streams is None:
                streams = []

            for stream in streams:
                yield StreamInfo.from_response(stream, strict=self._strict)

            # Update total if not set
            if total is None:
                total = response["total"]

            # Check if we've reached the end
            if not streams or offset + len(streams) >= total:
                break

            # Increment offset by the number of streams we received
            offset += len(streams)

    @overload
    async def create_stream(self, config: StreamConfig, /) -> Stream:
        """Create a new stream from a StreamConfig object."""
        ...

    @overload
    async def create_stream(self, *, name: str, **config) -> Stream:
        """Create a new stream with keyword arguments."""
        ...

    async def create_stream(self, config: StreamConfig | None = None, /, **kwargs) -> Stream:
        """Create a new stream.

        Args:
            config: A StreamConfig object to create the stream from (positional-only)
            **kwargs: Stream configuration parameters as keyword arguments

        Returns:
            The created Stream object

        Raises:
            ValueError: If stream name is not provided
            StreamNameAlreadyInUseError: If a stream with this name already exists
            JetStreamError: For other JetStream API errors
        """
        if config is None:
            # Create StreamConfig from kwargs with dict-to-dataclass conversion
            config = StreamConfig.from_kwargs(**kwargs)

        # Validate stream name
        if config.name is None:
            raise ValueError("StreamConfig must have a name")

        # Convert StreamConfig to API request format and create stream
        config_dict = config.to_request()
        try:
            response = await self._api.stream_create(config.name, **config_dict)
        except JetStreamError as e:
            if e.error_code == ErrorCode.STREAM_NAME_IN_USE:
                raise StreamNameAlreadyInUseError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        info = StreamInfo.from_response(response, strict=self._strict)
        return Stream(self, config.name, info)

    async def update_stream(self, **config) -> StreamInfo:
        """Update an existing stream.

        Args:
            **config: Stream configuration parameters (must include 'name')

        Returns:
            Updated StreamInfo

        Raises:
            ValueError: If 'name' is not provided in config
            StreamNotFoundError: If the stream does not exist
            JetStreamError: For other JetStream API errors
        """
        name = config.get("name")
        if name is None:
            raise ValueError("Stream name is required for update")
        try:
            response = await self._api.stream_update(name, **config)
        except JetStreamError as e:
            if e.error_code == ErrorCode.STREAM_NOT_FOUND:
                raise StreamNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        return StreamInfo.from_response(response, strict=self._strict)

    async def delete_stream(self, name: str) -> bool:
        """Delete a stream.

        Args:
            name: Name of the stream to delete

        Returns:
            True if the stream was deleted

        Raises:
            StreamNotFoundError: If the stream does not exist
            JetStreamError: For other JetStream API errors
        """
        try:
            response = await self._api.stream_delete(name)
        except JetStreamError as e:
            if e.error_code == ErrorCode.STREAM_NOT_FOUND:
                raise StreamNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        return response["success"]

    async def get_stream_info(
        self,
        name: str,
        *,
        deleted_details: bool = False,
        subjects_filter: str | None = None,
        offset: int | None = None,
    ) -> StreamInfo:
        """Get information about a stream."""
        try:
            response = await self._api.stream_info(
                name,
                deleted_details=deleted_details,
                subjects_filter=subjects_filter,
                offset=offset,
            )
        except JetStreamError as e:
            if e.error_code == ErrorCode.STREAM_NOT_FOUND:
                raise StreamNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        return StreamInfo.from_response(response, strict=self._strict)

    async def get_stream(self, name: str) -> Stream:
        """Get a stream by name.

        Args:
            name: Name of the stream to get

        Returns:
            The Stream object

        Raises:
            StreamNotFoundError: If the stream does not exist
            JetStreamError: For other JetStream API errors
        """
        info = await self.get_stream_info(name)
        return Stream(self, name, info)

    async def create_consumer(self, stream_name: str, name: str, durable_name: str | None = None, **config) -> Consumer:
        """Create a consumer for a stream.

        Args:
            stream_name: Name of the stream
            name: Name of the consumer
            durable_name: Optional durable name
            **config: Additional consumer configuration

        Returns:
            The created consumer

        Raises:
            StreamNotFoundError: If the stream does not exist
            MaximumConsumersLimitError: If maximum consumers limit is reached
            JetStreamError: For other JetStream API errors
        """
        # Get the stream first
        stream = await self.get_stream(stream_name)

        # Prepare consumer configuration
        consumer_config = {"name": name}
        if durable_name:
            consumer_config["durable_name"] = durable_name
        consumer_config.update(config)

        # Create the consumer via the stream (using keyword arguments)
        return await stream.create_consumer(**consumer_config)

    async def get_consumer(self, stream_name: str, consumer_name: str) -> Consumer:
        """Get a consumer by name.

        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer

        Returns:
            The consumer

        Raises:
            StreamNotFoundError: If the stream does not exist
            ConsumerNotFoundError: If the consumer does not exist
            JetStreamError: For other JetStream API errors
        """
        stream = await self.get_stream(stream_name)
        return await stream.get_consumer(consumer_name)

    async def delete_consumer(self, stream_name: str, consumer_name: str) -> bool:
        """Delete a consumer.

        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer

        Returns:
            True if the consumer was deleted

        Raises:
            StreamNotFoundError: If the stream does not exist
            ConsumerNotFoundError: If the consumer does not exist
            JetStreamError: For other JetStream API errors
        """
        stream = await self.get_stream(stream_name)
        return await stream.delete_consumer(consumer_name)

    async def update_consumer(self, stream_name: str, consumer_name: str, **config) -> Consumer:
        """Update a consumer.

        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            **config: New consumer configuration

        Returns:
            The updated consumer

        Raises:
            StreamNotFoundError: If the stream does not exist
            ConsumerNotFoundError: If the consumer does not exist
            JetStreamError: For other JetStream API errors
        """
        stream = await self.get_stream(stream_name)
        return await stream.update_consumer(name=consumer_name, **config)

    async def create_or_update_consumer(self, stream_name: str, **config) -> Consumer:
        """Create or update a consumer.

        This method will either create a consumer if it does not exist or update
        an existing consumer (if possible). This is an idempotent operation.

        Note: Some consumer configuration fields cannot be updated after creation
        (e.g., max_waiting must be set during creation).

        Args:
            stream_name: Name of the stream
            **config: Consumer configuration (must include 'name')

        Returns:
            The created or updated consumer

        Raises:
            ValueError: If 'name' is not provided in config
            StreamNotFoundError: If the stream does not exist
            MaximumConsumersLimitError: If maximum consumers limit is reached
            JetStreamError: For other JetStream API errors
        """
        stream = await self.get_stream(stream_name)
        return await stream.create_or_update_consumer(**config)

    async def ordered_consumer(
        self, stream_name: str, config: OrderedConsumerConfig | None = None, /, **kwargs
    ) -> Consumer:
        """Create an ordered consumer for a stream.

        Ordered consumers are ephemeral, client-managed pull consumers that
        guarantee in-order message delivery. The library automatically recreates
        the underlying server-side consumer when sequence gaps or errors are
        detected.

        Args:
            stream_name: Name of the stream
            config: An OrderedConsumerConfig object (positional-only)
            **kwargs: Configuration parameters as keyword arguments

        Returns:
            An ordered consumer that implements the Consumer protocol

        Raises:
            StreamNotFoundError: If the stream does not exist
            JetStreamError: For other JetStream API errors
        """
        stream = await self.get_stream(stream_name)
        if config is not None:
            return await stream.ordered_consumer(config)
        return await stream.ordered_consumer(**kwargs)

    async def consumer_names(self, stream_name: str) -> AsyncIterator[str]:
        """Get an async iterator over all consumer names for a stream.

        Args:
            stream_name: Name of the stream

        Yields:
            Consumer names one at a time
        """
        offset = 0
        total = None

        while True:
            response = await self._api.consumer_names(stream_name, offset=offset)
            consumers = response.get("consumers", [])

            if consumers is None:
                consumers = []

            for name in consumers:
                yield name

            # Update total if not set
            if total is None:
                total = response["total"]

            # Check if we've reached the end
            if not consumers or offset + len(consumers) >= total:
                break

            # Increment offset
            offset += len(consumers)

    async def list_consumers(self, stream_name: str) -> AsyncIterator[ConsumerInfo]:
        """Get an async iterator over all consumer info objects for a stream.

        Args:
            stream_name: Name of the stream

        Yields:
            ConsumerInfo objects one at a time
        """
        offset = 0
        total = None

        while True:
            response = await self._api.consumer_list(stream_name, offset=offset)
            consumers = response.get("consumers", [])

            if consumers is None:
                consumers = []

            for consumer in consumers:
                yield ConsumerInfo.from_response(consumer, strict=self._strict)

            # Update total if not set
            if total is None:
                total = response["total"]

            # Check if we've reached the end
            if not consumers or offset + len(consumers) >= total:
                break

            # Increment offset
            offset += len(consumers)

    async def get_consumer_info(self, stream_name: str, consumer_name: str) -> ConsumerInfo:
        """Get consumer info.

        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer

        Returns:
            Consumer information
        """
        try:
            response = await self._api.consumer_info(stream_name, consumer_name)
        except JetStreamError as e:
            if e.error_code == ErrorCode.CONSUMER_NOT_FOUND:
                raise ConsumerNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        return ConsumerInfo.from_response(response, strict=self._strict)

    async def account_info(self) -> AccountInfo:
        """Get account information.

        Returns:
            Account information including limits and usage

        Raises:
            JetStreamNotEnabledError: If JetStream is not enabled on the server
            JetStreamNotEnabledForAccountError: If JetStream is not enabled for this account
            JetStreamError: For other JetStream API errors
        """
        try:
            response = await self._api.account_info()
        except NoRespondersError as e:
            # No responders means JetStream is not enabled on the server.
            raise JetStreamNotEnabledError(
                "JetStream not enabled", code=503, error_code=ErrorCode.JETSTREAM_NOT_ENABLED
            ) from e
        except JetStreamError as e:
            if e.error_code == ErrorCode.JETSTREAM_NOT_ENABLED_FOR_ACCOUNT:
                raise JetStreamNotEnabledForAccountError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            if e.error_code == ErrorCode.JETSTREAM_NOT_ENABLED:
                raise JetStreamNotEnabledError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        return AccountInfo.from_response(response, strict=self._strict)

    async def get_message(self, stream: str, sequence: int) -> StreamMessage:
        """Get a message directly from a stream by sequence number.

        This is a direct message get that requires the stream to have allow_direct=true.
        For streams without direct access enabled, use Stream.get_message instead.

        Args:
            stream: Name of the stream to get the message from
            sequence: The sequence number of the message to get

        Returns:
            The stream message including subject, data, headers, etc.

        Raises:
            MessageNotFoundError: If the message does not exist
            JetStreamError: For other JetStream API errors
        """
        try:
            response = await self._api.stream_msg_get(stream, seq=sequence)
        except JetStreamError as e:
            if e.error_code == ErrorCode.MESSAGE_NOT_FOUND:
                raise MessageNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        message = response["message"]

        # Decode base64 data if present
        data = None
        if "data" in message:
            data = base64.b64decode(message["data"])

        # Decode base64 headers if present
        headers = None
        if "hdrs" in message:
            try:
                headers_bytes = base64.b64decode(message["hdrs"])
                # parse_headers returns dict[str, list[str]]
                parsed_headers, _status_code, _status_description = parse_headers(headers_bytes)
                if parsed_headers:
                    headers = Headers(parsed_headers)
            except Exception:
                # If we can't parse headers, just set to None
                headers = None

        return StreamMessage(
            subject=message["subject"],
            sequence=message["seq"],
            data=data or b"",
            time=datetime.fromisoformat(message["time"].replace("Z", "+00:00")),
            headers=headers,
        )

    async def get_last_message_for_subject(self, stream: str, subject: str) -> StreamMessage:
        """Get the last message for a subject directly from a stream.

        This is a direct message get that requires the stream to have allow_direct=true.
        For streams without direct access enabled, use Stream.get_last_message_for_subject instead.

        Args:
            stream: Name of the stream to get the message from
            subject: The subject to get the last message for

        Returns:
            The stream message including subject, data, headers, etc.
        """
        try:
            response = await self._api.stream_msg_get(stream, last_by_subj=subject)
        except JetStreamError as e:
            if e.error_code == ErrorCode.MESSAGE_NOT_FOUND:
                raise MessageNotFoundError(
                    e.description, code=e.code, error_code=e.error_code, description=e.description
                ) from e
            raise
        message = response["message"]

        # Decode base64 data if present
        data = None
        if "data" in message:
            data = base64.b64decode(message["data"])

        # Decode base64 headers if present
        headers = None
        if "hdrs" in message:
            try:
                headers_bytes = base64.b64decode(message["hdrs"])
                # parse_headers returns dict[str, list[str]]
                parsed_headers, _status_code, _status_description = parse_headers(headers_bytes)
                if parsed_headers:
                    headers = Headers(parsed_headers)
            except Exception:
                # If we can't parse headers, just set to None
                headers = None

        return StreamMessage(
            subject=message["subject"],
            sequence=message["seq"],
            data=data or b"",
            time=datetime.fromisoformat(message["time"].replace("Z", "+00:00")),
            headers=headers,
        )


def new(client: Client, prefix: str = "$JS.API", domain: str | None = None, strict: bool = False) -> JetStream:
    """Create a new JetStream instance.

    Args:
        client: NATS client
        prefix: API prefix
        domain: JetStream domain
        strict: Enable strict mode for from_response methods

    Returns:
        A new JetStream instance
    """
    return JetStream(client, prefix, domain, strict)


__all__ = [
    # Entry point
    "new",
    # Core classes
    "JetStream",
    "Consumer",
    "ConsumerInfo",
    "ConsumerReset",
    "Stream",
    "StreamAlternate",
    "StreamConfig",
    "StreamConsumerLimits",
    "StreamInfo",
    "StreamMessage",
    "StreamSource",
    "StreamSourceInfo",
    "StreamState",
    "ClusterInfo",
    "PeerInfo",
    "Placement",
    "Republish",
    "ExternalStreamSource",
    "StreamConsumerSource",
    "SubjectTransform",
    "AccountInfo",
    "AccountLimits",
    "Tier",
    "APIStats",
    "PublishAck",
    # Ordered consumer
    "OrderedConsumerConfig",
    # Errors
    "ErrorCode",
    "JetStreamError",
    "ConsumerDeletedError",
    "ConsumerInvalidResetError",
    "ConsumerNotFoundError",
    "JetStreamNotEnabledError",
    "JetStreamNotEnabledForAccountError",
    "MaximumConsumersLimitError",
    "MessageNotFoundError",
    "OrderedConsumerClosedError",
    "OrderedConsumerResetError",
    "StreamNameAlreadyInUseError",
    "StreamNotFoundError",
]
