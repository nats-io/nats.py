import asyncio
import json
import random
import unittest
from datetime import datetime, timezone

import nats.micro
from nats.micro import *
from nats.micro.request import *
from nats.micro.service import *

import nats
from tests.utils import SingleServerTestCase, async_test


class ServiceStatsTest(unittest.TestCase):
    def test_from_dict_go_service(self):
        # As encoded by nats.go: nanosecond start time, and no data without a stats handler.
        payload = """{
            "name": "svc", "id": "u6YyU1jrFz3LQbWkbjQGbk", "version": "0.1.0", "metadata": {},
            "type": "io.nats.micro.v1.stats_response",
            "started": "2026-12-01T10:20:30.123456789Z",
            "endpoints": [{
                "name": "echo", "subject": "echo", "queue_group": "q",
                "num_requests": 1, "num_errors": 0, "last_error": "",
                "processing_time": 1000, "average_processing_time": 1000
            }]
        }"""
        stats = ServiceStats.from_dict(json.loads(payload))
        self.assertEqual(stats.started, datetime(2026, 12, 1, 10, 20, 30, 123456, tzinfo=timezone.utc))
        self.assertEqual(stats.endpoints[0].num_requests, 1)
        self.assertIsNone(stats.endpoints[0].data)

    def test_dict_round_trip(self):
        started = datetime(2026, 12, 1, 10, 20, 30, 123000, tzinfo=timezone.utc)
        stats = ServiceStats(id="id", name="svc", version="0.1.0", started=started)
        self.assertEqual(ServiceStats.from_dict(stats.to_dict()), stats)


class MicroServiceTest(SingleServerTestCase):
    def test_invalid_service_name(self):
        with self.assertRaises(ValueError) as context:
            ServiceConfig(name="", version="0.1.0")
            self.assertEqual(str(context.exception), "Name cannot be empty.")

        with self.assertRaises(ValueError) as context:
            ServiceConfig(name="test.service@!", version="0.1.0")
            self.assertEqual(
                str(context.exception),
                "Invalid name. It must contain only alphanumeric characters, dashes, and underscores.",
            )

    def test_invalid_service_version(self):
        with self.assertRaises(ValueError) as context:
            ServiceConfig(name="test_service", version="abc")
            self.assertEqual(
                str(context.exception),
                "Invalid version. It must follow semantic versioning (e.g., 1.0.0, 2.1.3-alpha.1).",
            )

    def test_invalid_endpoint_subject(self):
        async def noop_handler(request: Request) -> None:
            pass

        with self.assertRaises(ValueError) as context:
            EndpointConfig(
                name="test_service",
                subject="endpoint subject",
                handler=noop_handler,
            )
        self.assertEqual(
            str(context.exception),
            "Invalid subject. Subject must not contain spaces, and can only have '>' at the end.",
        )

    @async_test
    async def test_service_basics(self):
        nc = await nats.connect()
        svcs = []

        async def add_handler(request: Request):
            if random.random() < 0.1:
                await request.respond_error("500", "Unexpected error!")
                return

            await asyncio.sleep(0.005 + random.random() * 0.005)
            await request.respond(b"42")

        service_config = ServiceConfig(
            name="CoolAddService",
            version="0.1.0",
            description="Add things together",
            metadata={"basic": "metadata"},
        )

        endpoint_config = EndpointConfig(name="default", subject="svc.add", handler=add_handler)

        for _ in range(5):
            svc = await add_service(nc, service_config)
            await svc.add_endpoint(endpoint_config)
            svcs.append(svc)

        for _ in range(50):
            await nc.request("svc.add", json.dumps({"x": 22, "y": 11}).encode("utf-8"))

        for svc in svcs:
            info = svc.info()
            assert info.name == "CoolAddService"
            assert info.description == "Add things together"
            assert info.version == "0.1.0"
            assert info.metadata == {"basic": "metadata"}

        info_subject = control_subject(ServiceVerb.INFO, "CoolAddService")
        info_response = await nc.request(info_subject)
        info = ServiceInfo.from_dict(json.loads(info_response.data.decode()))

        ping_reply = nc.new_inbox()
        ping_subscription = await nc.subscribe(ping_reply)

        stats_subject = control_subject(ServiceVerb.PING, "CoolAddService")
        await nc.publish(stats_subject, reply=ping_reply)

        ping_responses = []
        while True:
            try:
                ping_responses.append(await ping_subscription.next_msg(timeout=0.25))
            except:
                break

        assert len(ping_responses) == 5

        stats_reply = nc.new_inbox()
        stats_subscription = await nc.subscribe(stats_reply)

        stats_subject = control_subject(ServiceVerb.STATS, "CoolAddService")
        await nc.publish(stats_subject, reply=stats_reply)

        stats_responses = []
        while True:
            try:
                stats_responses.append(await stats_subscription.next_msg(timeout=0.25))
            except:
                break

        assert len(stats_responses) == 5
        stats = [ServiceStats.from_dict(json.loads(response.data.decode())) for response in stats_responses]
        total_requests = sum([stat.endpoints[0].num_requests for stat in stats])
        assert total_requests == 50

    @async_test
    async def test_add_service(self):
        async def noop_handler(request: Request):
            pass

        sub_tests = {
            "no_endpoint": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                    metadata={"basic": "metadata"},
                ),
                "expected_ping": ServicePing(
                    id="*",
                    type="io.nats.micro.v1.ping_response",
                    name="test_service",
                    version="0.1.0",
                    metadata={"basic": "metadata"},
                ),
            },
            "with_single_endpoint": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="test",
                        subject="test",
                        handler=noop_handler,
                        metadata={"basic": "endpoint_metadata"},
                    ),
                ],
                "expected_ping": ServicePing(
                    id="*",
                    name="test_service",
                    version="0.1.0",
                    metadata={},
                ),
            },
            "with_multiple_endpoints": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="foo",
                        handler=noop_handler,
                    ),
                    EndpointConfig(
                        name="bar",
                        handler=noop_handler,
                    ),
                    EndpointConfig(
                        name="baz",
                        handler=noop_handler,
                    ),
                ],
                "expected_ping": ServicePing(
                    id="*",
                    name="test_service",
                    version="0.1.0",
                    metadata={},
                ),
            },
        }

        nc = await nats.connect()
        for name, data in sub_tests.items():
            with self.subTest(name=name):
                service_config = data.get("service_config")
                assert service_config

                svc = await add_service(nc, service_config)

                endpoint_configs = data.get("endpoint_configs", [])
                for endpoint_config in endpoint_configs:
                    await svc.add_endpoint(endpoint_config)

                info = svc.info()
                assert len(info.endpoints) == len(endpoint_configs)

                subject = control_subject(ServiceVerb.PING, info.name, info.id)
                ping_response = await nc.request(subject, timeout=1)
                ping = ServicePing.from_dict(json.loads(ping_response.data))

                expected_ping = data["expected_ping"]
                assert expected_ping

                assert ping.id
                assert ping.name == expected_ping.name
                assert ping.version == expected_ping.version
                assert ping.metadata == expected_ping.metadata

                await svc.stop()
                assert svc.stopped

    @async_test
    async def test_groups(self):
        sub_tests = {
            "no_groups": {
                "name": "no groups",
                "endpoint_name": "foo",
                "expected_endpoint": {"name": "foo", "subject": "foo"},
            },
            "single_group": {
                "name": "single group",
                "endpoint_name": "foo",
                "group_names": ["g1"],
                "expected_endpoint": {"name": "foo", "subject": "g1.foo"},
            },
            "single_empty_group": {
                "name": "single empty group",
                "endpoint_name": "foo",
                "group_names": [""],
                "expected_endpoint": {"name": "foo", "subject": "foo"},
            },
            "empty_groups": {
                "name": "empty groups",
                "endpoint_name": "foo",
                "group_names": ["", "g1", ""],
                "expected_endpoint": {"name": "foo", "subject": "g1.foo"},
            },
            "multiple_groups": {
                "endpoint_name": "foo",
                "group_names": ["g1", "g2", "g3"],
                "expected_endpoint": {"name": "foo", "subject": "g1.g2.g3.foo"},
            },
        }

        nc = await nats.connect()

        for name, data in sub_tests.items():
            with self.subTest(name=name):

                async def noop_handler(_):
                    pass

            svc = await add_service(nc, ServiceConfig(name="test_service", version="0.0.1"))

            group = svc
            for group_name in data.get("group_names", []):
                group = group.add_group(name=group_name)

            await group.add_endpoint(name=data["endpoint_name"], handler=noop_handler)

            info = svc.info()
            assert info.endpoints
            assert len(info.endpoints) == 1
            expected_endpoint = EndpointInfo(**data["expected_endpoint"], queue_group="q")
            assert info.endpoints[0].name == expected_endpoint.name
            assert info.endpoints[0].subject == expected_endpoint.subject

            await svc.stop()

    @async_test
    async def test_monitoring_handlers(self):
        async def noop_handler(request: Request):
            pass

        service_config = ServiceConfig(
            name="test_service",
            version="0.1.0",
        )

        endpoint_config = EndpointConfig(
            name="default",
            subject="test.func",
            handler=noop_handler,
            metadata={"basic": "schema"},
        )

        nc = await nats.connect()
        await nc.flush()

        svc = await add_service(nc, service_config)
        await svc.add_endpoint(endpoint_config)

        sub_tests = {
            "ping_all": {
                "subject": "$SRV.PING",
                "expected_response": {
                    "type": "io.nats.micro.v1.ping_response",
                    "name": "test_service",
                    "version": "0.1.0",
                    "id": svc.id,
                    "metadata": {},
                },
            },
            "ping_name": {
                "subject": "$SRV.PING.test_service",
                "expected_response": {
                    "type": "io.nats.micro.v1.ping_response",
                    "name": "test_service",
                    "version": "0.1.0",
                    "id": svc.id,
                    "metadata": {},
                },
            },
            "ping_id": {
                "subject": f"$SRV.PING.test_service.{svc.id}",
                "expected_response": {
                    "type": "io.nats.micro.v1.ping_response",
                    "name": "test_service",
                    "version": "0.1.0",
                    "id": svc.id,
                    "metadata": {},
                },
            },
            "info_all": {
                "subject": "$SRV.INFO",
                "expected_response": {
                    "type": "io.nats.micro.v1.info_response",
                    "name": "test_service",
                    "description": "",
                    "version": "0.1.0",
                    "id": svc.id,
                    "endpoints": [
                        {
                            "name": "default",
                            "subject": "test.func",
                            "queue_group": "q",
                            "metadata": {"basic": "schema"},
                        }
                    ],
                    "metadata": {},
                },
            },
            "info_name": {
                "subject": "$SRV.INFO.test_service",
                "expected_response": {
                    "type": "io.nats.micro.v1.info_response",
                    "name": "test_service",
                    "description": "",
                    "version": "0.1.0",
                    "id": svc.id,
                    "endpoints": [
                        {
                            "name": "default",
                            "subject": "test.func",
                            "queue_group": "q",
                            "metadata": {"basic": "schema"},
                        }
                    ],
                    "metadata": {},
                },
            },
            "info_id": {
                "subject": f"$SRV.INFO.test_service.{svc.id}",
                "expected_response": {
                    "type": "io.nats.micro.v1.info_response",
                    "name": "test_service",
                    "description": "",
                    "version": "0.1.0",
                    "id": svc.id,
                    "endpoints": [
                        {
                            "name": "default",
                            "subject": "test.func",
                            "queue_group": "q",
                            "metadata": {"basic": "schema"},
                        }
                    ],
                    "metadata": {},
                },
            },
        }

        for name, data in sub_tests.items():
            with self.subTest(name=name):
                response = await nc.request(data["subject"], timeout=1)
                response_data = json.loads(response.data)
                expected_response = data["expected_response"]
                assert response_data == expected_response

        await svc.stop()

    @async_test
    async def test_service_stats(self):
        async def handler(request: Request):
            await request.respond(b"ok")

        sub_tests = {
            "stats_handler": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="default",
                        subject="test.func",
                        handler=handler,
                        metadata={"test": "value"},
                    )
                ],
            },
            "with_stats_handler": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                    stats_handler=lambda endpoint: {"key": "val"},
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="default",
                        subject="test.func",
                        handler=handler,
                        metadata={"test": "value"},
                    )
                ],
                "expected_stats": {"key": "val"},
            },
            "with_endpoint": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.1.0",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="default",
                        subject="test.func",
                        handler=handler,
                        metadata={"test": "value"},
                    )
                ],
            },
        }

        nc = await nats.connect()

        for name, data in sub_tests.items():
            with self.subTest(name=name):
                svc = await add_service(nc, data["service_config"])

                for endpoint_config in data["endpoint_configs"]:
                    await svc.add_endpoint(endpoint_config)

                for _ in range(10):
                    response = await nc.request("test.func", b"msg", timeout=1)
                    assert response.data == b"ok"

                await nc.publish("test.func", b"err")
                await asyncio.sleep(1.0)

                info = svc.info()

                stats_subject = control_subject(ServiceVerb.STATS, "test_service")
                stats_response = await nc.request(stats_subject, b"", timeout=1)
                stats = ServiceStats.from_dict(json.loads(stats_response.data))

                assert len(stats.endpoints) == len(info.endpoints)
                assert len(stats.endpoints) == len(data["endpoint_configs"])

                assert stats.endpoints[0].subject == "test.func"
                assert stats.endpoints[0].num_requests == 11
                assert stats.endpoints[0].num_errors == 1
                assert stats.endpoints[0].processing_time > 0
                assert stats.endpoints[0].average_processing_time > 0

                assert stats.endpoints[0].data == data.get("expected_stats")

                await svc.stop()

    @async_test
    async def test_request_respond(self):
        sub_tests = {
            "empty_response": {
                "respond_data": b"",
                "expected_response": b"",
            },
            "byte_response": {
                "respond_data": b"OK",
                "expected_response": b"OK",
            },
            "byte_response_with_headers": {
                "respond_headers": {"key": "value"},
                "respond_data": b"OK",
                "expected_response": b"OK",
                "expected_headers": {"key": "value"},
            },
        }

        nc = await nats.connect()
        for name, data in sub_tests.items():
            with self.subTest(name=name):

                async def handler(request: Request):
                    await request.respond(
                        data["respond_data"],
                        headers=data.get("respond_headers"),
                    )

                svc = await add_service(
                    nc,
                    ServiceConfig(
                        name="CoolService",
                        version="0.1.0",
                        description="test service",
                    ),
                )
                await svc.add_endpoint(EndpointConfig(name="default", subject="test.func", handler=handler))

                response = await nc.request(
                    "test.func",
                    data["respond_data"],
                    headers=data.get("respond_headers"),
                    timeout=0.5,
                )

                assert response.data == data["expected_response"]
                assert response.headers == data.get("expected_headers")

                await svc.stop()

    def test_control_subject(self):
        sub_tests = {
            "ping_all": {
                "verb": ServiceVerb.PING,
                "expected_subject": "$SRV.PING",
            },
            "ping_name": {
                "name": "PING name",
                "verb": ServiceVerb.PING,
                "name": "test",
                "expected_subject": "$SRV.PING.test",
            },
            "ping_id": {
                "verb": ServiceVerb.PING,
                "name": "test",
                "id": "123",
                "expected_subject": "$SRV.PING.test.123",
            },
        }

        for name, data in sub_tests.items():
            with self.subTest(name=name):
                subject = control_subject(data["verb"], name=data.get("name"), id=data.get("id"))
                assert subject == data["expected_subject"]

    @async_test
    async def test_custom_queue_group(self):
        async def noop_handler(request: Request):
            pass

        sub_tests = {
            "default_queue_group": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.0.1",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="foo",
                        handler=noop_handler,
                    ),
                ],
                "expected_queue_groups": {
                    "foo": "q",
                },
            },
            "custom_queue_group_on_service_config": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.0.1",
                    queue_group="custom",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="foo",
                        subject="foo",
                        handler=noop_handler,
                    ),
                ],
                "expected_queue_groups": {
                    "foo": "custom",
                },
            },
            "endpoint_config_overriding_queue_groups": {
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.0.1",
                    queue_group="q-config",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="foo",
                        queue_group="q-foo",
                        handler=noop_handler,
                    ),
                ],
                "expected_queue_groups": {
                    "foo": "q-foo",
                },
            },
            "empty_queue_group_in_option_inherit_from_parent": {
                "name": "empty queue group in option, inherit from parent",
                "service_config": ServiceConfig(
                    name="test_service",
                    version="0.0.1",
                    queue_group="q-service",
                ),
                "endpoint_configs": [
                    EndpointConfig(
                        name="foo",
                        queue_group=None,
                        handler=noop_handler,
                    ),
                    EndpointConfig(
                        name="bar",
                        queue_group="",
                        handler=noop_handler,
                    ),
                ],
                "expected_queue_groups": {
                    "foo": "q-service",
                    "bar": "q-service",
                },
            },
        }

        nc = await nats.connect()

        for name, data in sub_tests.items():
            with self.subTest(name=name):
                svc = await add_service(nc, data["service_config"])

                for endpoint_config in data.get("endpoint_configs", []):
                    await svc.add_endpoint(endpoint_config)

                info = svc.info()

                assert len(info.endpoints) == len(data["expected_queue_groups"])
                for endpoint in info.endpoints:
                    assert endpoint.queue_group == data["expected_queue_groups"][endpoint.name]

                await svc.stop()

    @async_test
    async def test_custom_queue_group_multiple_responses(self):
        nc = await nats.connect()
        svcs = []
        for i in range(5):

            async def handler(request: Request):
                await asyncio.sleep(0.01)
                await request.respond(str(i).encode())

            svc = await add_service(
                nc,
                ServiceConfig(
                    name="test_service",
                    version="0.0.1",
                    queue_group=f"q-{i}",
                ),
            )

            await svc.add_endpoint(
                EndpointConfig(
                    name="foo",
                    handler=handler,
                )
            )
            svcs.append(svc)

        reply = nc.new_inbox()
        await nc.publish("foo", b"req", reply=reply)
        sub = await nc.subscribe(reply)

        responses = []
        for _ in range(5):
            msg = await sub.next_msg(timeout=2)
            responses.append(msg)

        assert len(responses) == 5

        await sub.unsubscribe()
        for svc in svcs:
            await svc.stop()

    def test_invalid_queue_group(self):
        async def noop_handler(request: Request) -> None:
            pass

        for queue_group in ("with space", "with.dot", "with*star", "with>gt", "trailing\n"):
            with self.subTest(queue_group=queue_group):
                with self.assertRaises(ValueError):
                    ServiceConfig(name="test_service", version="0.1.0", queue_group=queue_group)

                with self.assertRaises(ValueError):
                    GroupConfig(name="group", queue_group=queue_group)

                with self.assertRaises(ValueError):
                    EndpointConfig(name="endpoint", handler=noop_handler, queue_group=queue_group)

    @async_test
    async def test_endpoint_subject_under_control_prefix_is_refused(self):
        async def noop_handler(request: Request) -> None:
            pass

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")

        with self.assertRaises(ValueError):
            await svc.add_endpoint(name="custom", subject="$SRV.custom", handler=noop_handler)

        with self.assertRaises(ValueError):
            await svc.add_group(name="$SRV").add_endpoint(name="custom", handler=noop_handler)

        assert svc.info().endpoints == []

        await svc.stop()
        await nc.close()

    @async_test
    async def test_metadata_is_copied(self):
        async def noop_handler(request: Request) -> None:
            pass

        nc = await nats.connect()

        service_metadata = {"region": "east"}
        endpoint_metadata = {"owner": "team-a"}

        svc = await add_service(nc, name="test_service", version="0.1.0", metadata=service_metadata)
        await svc.add_endpoint(name="create", handler=noop_handler, metadata=endpoint_metadata)

        service_metadata["region"] = "west"
        endpoint_metadata["owner"] = "team-b"

        info = svc.info()
        info.metadata["region"] = "west"
        info.endpoints[0].metadata["owner"] = "team-b"

        info = svc.info()
        assert info.metadata == {"region": "east"}
        assert info.endpoints[0].metadata == {"owner": "team-a"}

        await svc.stop()
        await nc.close()

    @async_test
    async def test_info_without_description(self):
        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")

        response = await nc.request(control_subject(ServiceVerb.INFO, "test_service"), b"", timeout=1)
        assert json.loads(response.data)["description"] == ""

        await svc.stop()
        await nc.close()

    @async_test
    async def test_respond_error_is_counted_and_reset(self):
        async def handler(request: Request) -> None:
            if request.data == b"fail":
                await request.respond_error("500", "failed")
            else:
                await request.respond(b"ok")

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")
        await svc.add_endpoint(name="add", handler=handler)

        await nc.request("add", b"ok", timeout=1)
        response = await nc.request("add", b"fail", timeout=1)
        assert response.headers["Nats-Service-Error-Code"] == "500"

        stats = svc.stats()
        assert stats.endpoints[0].num_requests == 2
        assert stats.endpoints[0].num_errors == 1
        assert stats.endpoints[0].last_error == "500:failed"

        started = stats.started
        await svc.reset()

        stats = svc.stats()
        assert stats.started == started
        assert stats.endpoints[0].num_requests == 0
        assert stats.endpoints[0].num_errors == 0
        assert stats.endpoints[0].processing_time == 0
        assert stats.endpoints[0].average_processing_time == 0
        assert stats.endpoints[0].last_error is None

        await svc.stop()
        await nc.close()

    @async_test
    async def test_respond_error_refuses_empty_code_and_description(self):
        errors = []

        async def handler(request: Request) -> None:
            for code, description in (("", "failed"), ("500", "")):
                try:
                    await request.respond_error(code, description)
                except ValueError as error:
                    errors.append(error)

            await request.respond(b"ok")

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")
        await svc.add_endpoint(name="add", handler=handler)

        response = await nc.request("add", b"", timeout=1)
        assert response.data == b"ok"
        assert len(errors) == 2
        assert svc.stats().endpoints[0].num_errors == 0

        await svc.stop()
        await nc.close()

    @async_test
    async def test_stop_drains_requests_in_flight(self):
        async def handler(request: Request) -> None:
            await asyncio.sleep(0.2)
            await request.respond(b"ok")

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")
        await svc.add_endpoint(name="slow", handler=handler)

        pending = asyncio.create_task(nc.request("slow", b"", timeout=2))
        await asyncio.sleep(0.05)
        await svc.stop()

        response = await pending
        assert response.data == b"ok"

        await nc.close()

    @async_test
    async def test_respond_error_after_handler_returned_is_not_counted(self):
        late = []

        async def respond_late(request: Request) -> None:
            await asyncio.sleep(0.1)
            await request.respond_error("500", "failed")

        async def handler(request: Request) -> None:
            late.append(asyncio.create_task(respond_late(request)))

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")
        await svc.add_endpoint(name="add", handler=handler)

        response = await nc.request("add", b"", timeout=1)
        assert response.headers["Nats-Service-Error-Code"] == "500"
        await late[0]

        assert svc.stats().endpoints[0].num_errors == 0

        await svc.stop()
        await nc.close()

    @async_test
    async def test_service_error_with_empty_fields_still_gets_a_response(self):
        async def handler(request: Request) -> None:
            raise ServiceError("", "")

        nc = await nats.connect()
        svc = await add_service(nc, name="test_service", version="0.1.0")
        await svc.add_endpoint(name="add", handler=handler)

        response = await nc.request("add", b"", timeout=1)
        assert response.headers["Nats-Service-Error-Code"] == "500"
        assert response.headers["Nats-Service-Error"] != ""
        assert svc.stats().endpoints[0].num_errors == 1

        await svc.stop()
        await nc.close()
