"""Tests for nats-service."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

import pytest
from nats.client import Client
from nats.client.errors import NoRespondersError
from nats.service import (
    DEFAULT_PREFIX,
    DEFAULT_QUEUE_GROUP,
    ERROR_CODE_HEADER,
    ERROR_HEADER,
    INFO_RESPONSE_TYPE,
    NO_QUEUE_GROUP,
    PING_RESPONSE_TYPE,
    STATS_RESPONSE_TYPE,
    Request,
    ServiceError,
    add_service,
    control_subject,
)


async def _echo(request: Request) -> None:
    await request.respond(request.data)


async def test_invalid_name(client: Client) -> None:
    with pytest.raises(ValueError):
        await add_service(client, name="", version="0.1.0")
    with pytest.raises(ValueError):
        await add_service(client, name="bad name!", version="0.1.0")


async def test_invalid_subject(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        with pytest.raises(ValueError):
            await service.add_endpoint("echo", _echo, subject="")
        with pytest.raises(ValueError):
            await service.add_endpoint("echo", _echo, subject="has space")
        with pytest.raises(ValueError):
            await service.add_endpoint("echo", _echo, subject="a.>.b")


async def test_invalid_version(client: Client) -> None:
    with pytest.raises(ValueError):
        await add_service(client, name="svc", version="")
    with pytest.raises(ValueError):
        await add_service(client, name="svc", version="not-a-version")


async def test_invalid_prefix(client: Client) -> None:
    with pytest.raises(ValueError):
        await add_service(client, name="svc", version="0.1.0", prefix="bad prefix")
    with pytest.raises(ValueError):
        await add_service(client, name="svc", version="0.1.0", prefix="")


def test_control_subject_levels() -> None:
    assert control_subject("PING") == f"{DEFAULT_PREFIX}.PING"
    assert control_subject("PING", name="svc") == f"{DEFAULT_PREFIX}.PING.svc"
    assert control_subject("PING", name="svc", id="abc") == f"{DEFAULT_PREFIX}.PING.svc.abc"


async def test_add_service_and_ping(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        response = await client.request(control_subject("PING"), b"", timeout=1.0)

    payload = json.loads(response.data)
    assert payload["type"] == PING_RESPONSE_TYPE
    assert payload["name"] == "svc"
    assert payload["id"] == service.id
    assert payload["version"] == "0.1.0"
    assert payload["metadata"] == {}


async def test_add_endpoint_requires_started_service(client: Client) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    with pytest.raises(RuntimeError, match="not started"):
        await service.add_endpoint("echo", _echo)


async def test_add_service_can_be_awaited_directly(client: Client) -> None:
    service = await add_service(client, name="svc", version="0.1.0")
    async with service:
        response = await client.request(control_subject("PING"), b"", timeout=1.0)

    assert json.loads(response.data)["id"] == service.id
    assert service.stopped


async def test_failed_start_rolls_back_and_is_retryable(client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    real_subscribe = client.subscribe
    calls = 0

    async def failing_subscribe(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls >= 4:
            raise RuntimeError("subscribe boom")
        return await real_subscribe(*args, **kwargs)

    monkeypatch.setattr(client, "subscribe", failing_subscribe)
    with pytest.raises(RuntimeError, match="subscribe boom"):
        await service

    # A partial start must not wedge the service or leak control subscriptions.
    assert service._running is False
    assert service._control_subscriptions == []
    assert service._control_tasks == []

    # With subscribe working again, the same service can be started fresh.
    monkeypatch.setattr(client, "subscribe", real_subscribe)
    async with service:
        response = await client.request(control_subject("PING"), b"", timeout=1.0)
    assert json.loads(response.data)["id"] == service.id


async def test_concurrent_starts_wait_for_control_subscriptions(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    real_subscribe = client.subscribe
    release = asyncio.Event()

    async def slow_subscribe(*args, **kwargs):
        await release.wait()
        return await real_subscribe(*args, **kwargs)

    monkeypatch.setattr(client, "subscribe", slow_subscribe)
    first = asyncio.create_task(service._ensure_started())
    second = asyncio.create_task(service._ensure_started())
    await asyncio.sleep(0.05)

    # Neither caller may return before the control subscriptions exist.
    assert not first.done()
    assert not second.done()

    release.set()
    await asyncio.gather(first, second)
    assert len(service._control_subscriptions) == 9

    await service.stop()


async def test_ping_responds_on_all_three_subjects(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        for subject in (
            control_subject("PING"),
            control_subject("PING", name="svc"),
            control_subject("PING", name="svc", id=service.id),
        ):
            response = await client.request(subject, b"", timeout=1.0)
            payload = json.loads(response.data)
            assert payload["id"] == service.id


async def test_info_lists_endpoints(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0", description="d") as service:
        await service.add_endpoint("echo", _echo)
        response = await client.request(control_subject("INFO", name="svc"), b"", timeout=1.0)

    payload = json.loads(response.data)
    assert payload["type"] == INFO_RESPONSE_TYPE
    assert payload["description"] == "d"
    assert payload["endpoints"] == [
        {
            "name": "echo",
            "subject": "echo",
            "queue_group": DEFAULT_QUEUE_GROUP,
            "metadata": {},
        }
    ]


async def test_endpoint_handles_requests(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("echo", _echo)
        response = await client.request("echo", b"hello", timeout=1.0)
        assert response.data == b"hello"

        stats = service.stats()
        assert stats.endpoints[0].num_requests == 1
        assert stats.endpoints[0].num_errors == 0
        assert stats.endpoints[0].processing_time > 0
        assert stats.endpoints[0].average_processing_time > 0


async def test_endpoint_uses_explicit_subject(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("echo", _echo, subject="api.echo")
        response = await client.request("api.echo", b"hi", timeout=1.0)
        assert response.data == b"hi"


async def test_group_prefixes_subject(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        group = service.add_group("v1")
        await group.add_endpoint("echo", _echo)
        response = await client.request("v1.echo", b"hi", timeout=1.0)
        assert response.data == b"hi"

        nested = group.add_group("admin")
        await nested.add_endpoint("ping", _echo, subject="ping")
        response = await client.request("v1.admin.ping", b"yo", timeout=1.0)
        assert response.data == b"yo"


async def test_service_error_translates_to_headers(client: Client) -> None:
    async def boom(request: Request) -> None:
        raise ServiceError(418, "i'm a teapot")

    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("boom", boom)
        response = await client.request("boom", b"", timeout=1.0)

    assert response.headers is not None
    assert response.headers.get(ERROR_HEADER) == "i'm a teapot"
    assert response.headers.get(ERROR_CODE_HEADER) == "418"
    assert service.stats().endpoints[0].num_errors == 1


async def test_uncaught_exception_responds_with_500(client: Client) -> None:
    async def boom(request: Request) -> None:
        raise RuntimeError("oops")

    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("boom", boom)
        response = await client.request("boom", b"", timeout=1.0)

    assert response.headers is not None
    assert response.headers.get(ERROR_CODE_HEADER) == "500"
    assert response.headers.get(ERROR_HEADER) == "internal error"
    stats = service.stats()
    assert stats.endpoints[0].num_errors == 1
    assert "oops" in stats.endpoints[0].last_error


async def test_stats_payload(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("echo", _echo)
        await client.request("echo", b"a", timeout=1.0)
        await client.request("echo", b"b", timeout=1.0)
        response = await client.request(control_subject("STATS"), b"", timeout=1.0)

    payload = json.loads(response.data)
    assert payload["type"] == STATS_RESPONSE_TYPE
    assert payload["started"].endswith("Z")
    assert payload["endpoints"][0]["num_requests"] == 2
    assert payload["endpoints"][0]["queue_group"] == DEFAULT_QUEUE_GROUP


async def test_stats_handler_attaches_custom_data(client: Client) -> None:
    def stats_handler(stat):  # noqa: ANN001 — exercising public typing
        return {"label": stat.name}

    async with add_service(client, name="svc", version="0.1.0", stats_handler=stats_handler) as service:
        await service.add_endpoint("echo", _echo)
        await client.request("echo", b"x", timeout=1.0)
        response = await client.request(control_subject("STATS"), b"", timeout=1.0)

    payload = json.loads(response.data)
    assert payload["endpoints"][0]["data"] == {"label": "echo"}


async def test_unserializable_stats_data_keeps_control_loop_alive(client: Client) -> None:
    def stats_handler(stat):  # noqa: ANN001 — exercising public typing
        return object()

    async with add_service(client, name="svc", version="0.1.0", stats_handler=stats_handler) as service:
        await service.add_endpoint("echo", _echo)
        with pytest.raises(TimeoutError):
            await client.request(control_subject("STATS"), b"", timeout=0.5)
        response = await client.request(control_subject("PING"), b"", timeout=1.0)

    assert json.loads(response.data)["type"] == PING_RESPONSE_TYPE


async def test_reset_clears_stats(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("echo", _echo)
        await client.request("echo", b"x", timeout=1.0)
        assert service.stats().endpoints[0].num_requests == 1
        started = service.stats().started
        service.reset()
        assert service.stats().endpoints[0].num_requests == 0
        assert service.stats().started == started


@pytest.mark.parametrize("queue_group", ["has space", "has\ttab", "trailing\n", "a.b", "a*", "a>", "*", ">"])
async def test_invalid_queue_group(client: Client, queue_group: str) -> None:
    with pytest.raises(ValueError):
        await add_service(client, name="svc", version="0.1.0", queue_group=queue_group)
    async with add_service(client, name="svc", version="0.1.0") as service:
        with pytest.raises(ValueError):
            service.add_group("grp", queue_group=queue_group)
        with pytest.raises(ValueError):
            service.add_group("grp").add_group("sub", queue_group=queue_group)
        with pytest.raises(ValueError):
            await service.add_endpoint("echo", _echo, queue_group=queue_group)
        assert service.info().endpoints == []


async def test_endpoint_subject_under_control_prefix_is_refused(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        with pytest.raises(ValueError):
            await service.add_endpoint("custom", _echo, subject=f"{DEFAULT_PREFIX}.custom")
        with pytest.raises(ValueError):
            await service.add_endpoint("ping", _echo, subject=control_subject("PING", name="svc"))
        with pytest.raises(ValueError):
            await service.add_group(DEFAULT_PREFIX).add_endpoint("echo", _echo)
        assert service.info().endpoints == []

    async with add_service(client, name="svc", version="0.1.0", prefix="ACME") as service:
        with pytest.raises(ValueError):
            await service.add_endpoint("custom", _echo, subject="ACME.custom")
        with pytest.raises(ValueError):
            await service.add_endpoint("custom", _echo, subject=f"{DEFAULT_PREFIX}.custom")
        await service.add_endpoint("other", _echo, subject="ACMEX.custom")


async def test_respond_error_refuses_empty_description(client: Client) -> None:
    refused = asyncio.Event()

    async def reject(request: Request) -> None:
        try:
            await request.respond_error(400, "")
        except ValueError:
            refused.set()

    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("reject", reject)
        with pytest.raises(TimeoutError):
            await client.request("reject", b"", timeout=0.2)

    assert refused.is_set()
    assert service.stats().endpoints[0].num_errors == 0


def test_service_error_refuses_empty_description() -> None:
    with pytest.raises(ValueError):
        ServiceError(400, "")


async def test_no_queue_group_uses_normal_subscribe(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0", queue_group=NO_QUEUE_GROUP) as service:
        await service.add_endpoint("echo", _echo)
        assert service.info().endpoints[0].queue_group == ""


async def test_stop_is_idempotent(client: Client) -> None:
    service = await add_service(client, name="svc", version="0.1.0")
    await service.stop()
    await service.stop()
    assert service.stopped


@pytest.mark.parametrize("setup", ["startup", "endpoint"])
async def test_stop_waits_for_in_progress_setup(client: Client, monkeypatch: pytest.MonkeyPatch, setup: str) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    if setup == "endpoint":
        await service
    real_subscribe = client.subscribe
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated_subscribe(*args, **kwargs):
        subscription = await real_subscribe(*args, **kwargs)
        if not entered.is_set():
            entered.set()
            await release.wait()
        return subscription

    monkeypatch.setattr(client, "subscribe", gated_subscribe)
    operation = asyncio.create_task(
        service._ensure_started() if setup == "startup" else service.add_endpoint("echo", _echo)
    )
    await asyncio.wait_for(entered.wait(), 1)
    stopping = asyncio.create_task(service.stop())
    await asyncio.sleep(0)
    assert not stopping.done()
    late = asyncio.create_task(service.add_endpoint("late", _echo))
    release.set()
    await asyncio.wait_for(asyncio.gather(operation, stopping), 2)
    with pytest.raises(RuntimeError, match="service is stopped"):
        await asyncio.wait_for(late, 1)
    assert service.stopped
    assert not client._subscriptions

    monkeypatch.setattr(client, "subscribe", real_subscribe)
    for subject in (control_subject("PING", name="svc"), "echo"):
        with pytest.raises(NoRespondersError):
            await client.request(subject, b"", timeout=1)


async def test_handler_can_attempt_registration_while_stopping(client: Client) -> None:
    entered = asyncio.Event()
    proceed = asyncio.Event()
    service = await add_service(client, name="svc", version="0.1.0")

    async def handler(request: Request) -> None:
        entered.set()
        await proceed.wait()
        with pytest.raises(RuntimeError, match="service is stopped"):
            await service.add_endpoint("late", _echo)
        await request.respond(b"done")

    await service.add_endpoint("slow", handler)
    response = asyncio.create_task(client.request("slow", b"", timeout=2))
    await asyncio.wait_for(entered.wait(), 1)
    stopping = asyncio.create_task(service.stop())
    await asyncio.sleep(0)
    proceed.set()
    assert (await asyncio.wait_for(response, 2)).data == b"done"
    await asyncio.wait_for(stopping, 2)


async def test_stop_during_failed_start(client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    real_subscribe = client.subscribe
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def failing_subscribe(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 4:
            entered.set()
            await release.wait()
            raise RuntimeError("subscribe boom")
        return await real_subscribe(*args, **kwargs)

    monkeypatch.setattr(client, "subscribe", failing_subscribe)
    starting = asyncio.create_task(service._ensure_started())
    await asyncio.wait_for(entered.wait(), 1)
    stopping = asyncio.create_task(service.stop())
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(RuntimeError, match="subscribe boom"):
        await asyncio.wait_for(starting, 2)
    await asyncio.wait_for(stopping, 2)
    assert service.stopped
    assert not client._subscriptions


async def test_stop_drains_in_flight_requests(client: Client) -> None:
    started = asyncio.Event()
    proceed = asyncio.Event()

    async def slow(request: Request) -> None:
        started.set()
        await proceed.wait()
        await request.respond(b"done")

    service = await add_service(client, name="svc", version="0.1.0")
    await service.add_endpoint("slow", slow)

    response_task = asyncio.create_task(client.request("slow", b"", timeout=5.0))
    await started.wait()
    stop_task = asyncio.create_task(service.stop())
    await asyncio.sleep(0.05)
    proceed.set()

    response = await response_task
    await stop_task
    assert response.data == b"done"


def test_control_subject_requires_name_with_id() -> None:
    with pytest.raises(ValueError, match="name is required"):
        control_subject("PING", id="abc")


async def test_started_reflects_start_time(client: Client) -> None:
    service = add_service(client, name="svc", version="0.1.0")
    await asyncio.sleep(0.05)
    before_start = datetime.now(timezone.utc)
    async with service:
        assert service.stats().started >= before_start


async def test_respond_error_counts_as_endpoint_error(client: Client) -> None:
    async def reject(request: Request) -> None:
        await request.respond_error(400, "bad request")

    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("reject", reject)
        response = await client.request("reject", b"", timeout=1.0)

    assert response.headers is not None
    assert response.headers.get(ERROR_CODE_HEADER) == "400"
    stats = service.stats().endpoints[0]
    assert stats.num_requests == 1
    assert stats.num_errors == 1
    assert stats.last_error == "400: bad request"


async def test_stats_payload_omits_data_without_handler(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("echo", _echo)
        response = await client.request(control_subject("STATS"), b"", timeout=1.0)

    payload = json.loads(response.data)
    assert "data" not in payload["endpoints"][0]


async def test_nested_empty_group_name_does_not_add_separator(client: Client) -> None:
    async with add_service(client, name="svc", version="0.1.0") as service:
        group = service.add_group("v1").add_group("")
        await group.add_endpoint("echo", _echo)
        assert service.info().endpoints[0].subject == "v1.echo"
        response = await client.request("v1.echo", b"hi", timeout=1.0)
        assert response.data == b"hi"


async def test_service_is_stopped_when_client_closes(server) -> None:
    from nats.client import connect

    client = await connect(server.client_url)
    service = await add_service(client, name="svc", version="0.1.0")
    await service.add_endpoint("echo", _echo)
    assert not service.stopped

    await client.close()
    await asyncio.wait_for(service.wait_stopped(), timeout=1.0)
    # stop() after the connection is gone must still be a safe no-op.
    await service.stop()


async def test_respond_accepts_headers_instance(client: Client) -> None:
    from nats.client.message import Headers

    async def forward(request: Request) -> None:
        assert request.headers is not None
        headers = Headers(request.headers)
        headers.append("X-Tag", "b")
        await request.respond_error(400, "bad", headers=headers)

    async with add_service(client, name="svc", version="0.1.0") as service:
        await service.add_endpoint("forward", forward)
        response = await client.request("forward", b"", headers={"X-Tag": "a", "X-Trace": "t"}, timeout=1.0)

    assert response.headers is not None
    assert response.headers.get_all("X-Tag") == ["a", "b"]
    assert response.headers.get("X-Trace") == "t"
    assert response.headers.get(ERROR_CODE_HEADER) == "400"
