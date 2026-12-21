# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

import typing
from collections.abc import Iterator
from typing import Any

import pytest
from opentelemetry import metrics, propagate, trace
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

import dubbo
from dubbo import BidiStream, ClientStream, Dubbo, ReceiveStream, RpcError, SendStream, ServerStream, Status, Stream
from dubbo.config import (
    ApplicationConfig,
    ConsumerConfig,
    ProtocolConfig,
    ProviderConfig,
    ReferenceConfig,
    ServiceConfig,
)

pytestmark = pytest.mark.anyio


@dubbo.service("com.example.Greeter")
class Greeter(typing.Protocol):
    async def greet(self, name: str) -> str: ...

    async def fail(self, name: str) -> str: ...


@dubbo.service("com.example.StreamGreeter")
class StreamGreeter(typing.Protocol):
    def watch(self, name: str) -> ServerStream[str]: ...

    def collect(self) -> ClientStream[str, str]: ...

    def chat(self) -> BidiStream[str, str]: ...


@dubbo.service("com.example.StreamGreeter")
class StreamGreeterServicer(typing.Protocol):
    async def watch(self, name: str, stream: SendStream[str]) -> None: ...

    async def collect(self, stream: ReceiveStream[str]) -> str: ...

    async def chat(self, stream: Stream[str, str]) -> None: ...


class GreeterImpl(Greeter):
    def __init__(self, *, fail_first: int = 0) -> None:
        self._remaining_failures = fail_first

    async def greet(self, name: str) -> str:
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise RpcError(Status.UNAVAILABLE, "overloaded")
        return f"Hello, {name}!"

    async def fail(self, name: str) -> str:
        raise ValueError(f"unknown {name}")


class StreamGreeterImpl(StreamGreeterServicer):
    async def watch(self, name: str, stream: SendStream[str]) -> None:
        await stream.send(f"hi {name}")
        await stream.send(f"bye {name}")

    async def collect(self, stream: ReceiveStream[str]) -> str:
        names = [name async for name in stream]
        return ", ".join(names)

    async def chat(self, stream: Stream[str, str]) -> None:
        async for name in stream:
            await stream.send(f"echo {name}")


@pytest.fixture
def otel_metrics(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(metrics, "get_meter", provider.get_meter)
    yield reader
    provider.shutdown()


def _point(reader: InMemoryMetricReader, name: str, **expected_labels: str) -> Any:
    data = reader.get_metrics_data()
    assert data is not None
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name != name:
                    continue
                for dp in metric.data.data_points:
                    attrs = dict(dp.attributes or {})
                    if all(attrs.get(k) == v for k, v in expected_labels.items()):
                        return dp
    raise AssertionError(f"metric {name!r} with labels {expected_labels!r} not found")


@pytest.mark.parametrize("protocol", ["tri", "dubbo"])
async def test_otel_metrics_record_provider_and_consumer_calls_across_protocols(
    protocol: str, otel_metrics: InMemoryMetricReader
) -> None:
    provider = Dubbo(
        application=ApplicationConfig(name="greeter-server", metrics=True),
        protocols={protocol: ProtocolConfig(name=protocol, host="127.0.0.1", port=0)},
        provider=ProviderConfig(group="g", version="1.0"),
        env_prefix=None,
    )
    provider.export(GreeterImpl(), config=ServiceConfig(serialization="hessian2"))

    async with provider:
        [exported] = [url for url in provider.exported_urls if url.path == "com.example.Greeter"]
        consumer = Dubbo(
            application=ApplicationConfig(name="greeter-client", metrics=True),
            consumer=ConsumerConfig(
                references={
                    "com.example.Greeter": ReferenceConfig(
                        urls=(f"{protocol}://127.0.0.1:{exported.port}/com.example.Greeter",),
                        group="g",
                        version="1.0",
                        serialization="hessian2",
                    )
                },
            ),
            env_prefix=None,
        )
        greeter = consumer.refer(Greeter)

        async with consumer:
            assert await greeter.greet("Dubbo") == "Hello, Dubbo!"

    server_labels = {
        "application_name": "greeter-server",
        "interface": "com.example.Greeter",
        "method": "greet",
        "group": "g",
        "version": "1.0",
    }
    client_labels = {**server_labels, "application_name": "greeter-client"}

    for side, labels in [("provider", server_labels), ("consumer", client_labels)]:
        assert _point(otel_metrics, f"dubbo_{side}_requests_total", **labels).value == 1
        assert _point(otel_metrics, f"dubbo_{side}_requests_succeed_total", **labels).value == 1
        assert _point(otel_metrics, f"dubbo_{side}_requests_processing_total", **labels).value == 0
        hist = _point(otel_metrics, f"dubbo_{side}_rt_milliseconds_histogram", **labels)
        assert hist.count == 1
        assert hist.sum >= 0.0
        assert _point(otel_metrics, f"dubbo_{side}_rt_milliseconds_last", **labels).value >= 0.0


async def test_otel_metrics_record_each_retry_attempt_and_unavailable_failure(
    otel_metrics: InMemoryMetricReader,
) -> None:
    provider = Dubbo(
        application=ApplicationConfig(name="retry-server", metrics=True),
        protocols={"tri": ProtocolConfig(name="tri", host="127.0.0.1", port=0)},
        env_prefix=None,
    )
    provider.export(GreeterImpl(fail_first=1), config=ServiceConfig(serialization="hessian2"))

    async with provider:
        [exported] = [url for url in provider.exported_urls if url.path == "com.example.Greeter"]
        consumer = Dubbo(
            application=ApplicationConfig(name="retry-client", metrics=True),
            consumer=ConsumerConfig(
                references={
                    "com.example.Greeter": ReferenceConfig(
                        urls=(f"tri://127.0.0.1:{exported.port}/com.example.Greeter",),
                        retries=1,
                        serialization="hessian2",
                    )
                },
            ),
            env_prefix=None,
        )
        greeter = consumer.refer(Greeter)

        async with consumer:
            assert await greeter.greet("retry") == "Hello, retry!"

    for side, app_name in [("provider", "retry-server"), ("consumer", "retry-client")]:
        labels = {"application_name": app_name, "interface": "com.example.Greeter", "method": "greet"}
        assert _point(otel_metrics, f"dubbo_{side}_requests_total", **labels).value == 2
        assert _point(otel_metrics, f"dubbo_{side}_requests_succeed_total", **labels).value == 1
        assert _point(otel_metrics, f"dubbo_{side}_requests_failed_total", **labels).value == 1
        assert _point(otel_metrics, f"dubbo_{side}_requests_failed_service_unavailable_total", **labels).value == 1
        assert _point(otel_metrics, f"dubbo_{side}_requests_processing_total", **labels).value == 0


async def test_otel_metrics_record_refused_calls_before_token_filter(otel_metrics: InMemoryMetricReader) -> None:
    provider = Dubbo(
        application=ApplicationConfig(name="token-server", metrics=True),
        protocols={"tri": ProtocolConfig(name="tri", host="127.0.0.1", port=0)},
        env_prefix=None,
    )
    provider.export(GreeterImpl(), config=ServiceConfig(token="secret", serialization="hessian2"))

    async with provider:
        [exported] = [url for url in provider.exported_urls if url.path == "com.example.Greeter"]
        consumer = Dubbo(
            application=ApplicationConfig(name="token-client", metrics=True),
            consumer=ConsumerConfig(
                references={
                    "com.example.Greeter": ReferenceConfig(
                        urls=(f"tri://127.0.0.1:{exported.port}/com.example.Greeter",),
                        serialization="hessian2",
                    )
                },
            ),
            env_prefix=None,
        )
        greeter = consumer.refer(Greeter)

        async with consumer:
            with pytest.raises(RpcError) as exc_info:
                await greeter.greet("unauth")
            assert exc_info.value.status is Status.PERMISSION_DENIED

    labels = {"application_name": "token-server", "interface": "com.example.Greeter", "method": "greet"}
    assert _point(otel_metrics, "dubbo_provider_requests_total", **labels).value == 1
    assert _point(otel_metrics, "dubbo_provider_requests_failed_total", **labels).value == 1
    assert _point(otel_metrics, "dubbo_provider_requests_unknown_failed_total", **labels).value == 1
    assert _point(otel_metrics, "dubbo_provider_requests_processing_total", **labels).value == 0


async def test_otel_metrics_and_tracing_work_together_on_unary_and_streaming_calls(
    otel_metrics: InMemoryMetricReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    span_exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider(shutdown_on_exit=False)
    tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    propagator = CompositePropagator([TraceContextTextMapPropagator(), W3CBaggagePropagator()])
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: tracer_provider)
    monkeypatch.setattr(propagate, "get_global_textmap", lambda: propagator)

    provider = Dubbo(
        application=ApplicationConfig(name="stream-server", tracing=True, metrics=True),
        protocols={"tri": ProtocolConfig(name="tri", host="127.0.0.1", port=0)},
        env_prefix=None,
    )
    provider.export(StreamGreeterImpl(), config=ServiceConfig(serialization="hessian2"))

    async with provider:
        [exported] = [url for url in provider.exported_urls if url.path == "com.example.StreamGreeter"]
        consumer = Dubbo(
            application=ApplicationConfig(name="stream-client", tracing=True, metrics=True),
            consumer=ConsumerConfig(
                references={
                    "com.example.StreamGreeter": ReferenceConfig(
                        urls=(f"tri://127.0.0.1:{exported.port}/com.example.StreamGreeter",),
                        serialization="hessian2",
                    )
                },
            ),
            env_prefix=None,
        )
        client = consumer.refer(StreamGreeter)

        async with consumer:
            async with client.watch("Dubbo") as server_stream:
                assert [item async for item in server_stream] == ["hi Dubbo", "bye Dubbo"]

            async with client.collect() as client_stream:
                await client_stream.send("a")
                await client_stream.send("b")
                await client_stream.end()
                assert await client_stream.receive() == "a, b"

            async with client.chat() as bidi_stream:
                await bidi_stream.send("x")
                await bidi_stream.end()
                assert [item async for item in bidi_stream] == ["echo x"]

    for method in ("watch", "collect", "chat"):
        for side, app_name in [("provider", "stream-server"), ("consumer", "stream-client")]:
            labels = {"application_name": app_name, "interface": "com.example.StreamGreeter", "method": method}
            assert _point(otel_metrics, f"dubbo_{side}_requests_total", **labels).value == 1
            assert _point(otel_metrics, f"dubbo_{side}_requests_succeed_total", **labels).value == 1
            assert _point(otel_metrics, f"dubbo_{side}_requests_processing_total", **labels).value == 0

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 6


@pytest.mark.parametrize("protocol", ["dubbo", "tri"])
async def test_otel_metrics_classify_handler_exceptions_across_protocols(
    protocol: str, otel_metrics: InMemoryMetricReader
) -> None:
    provider = Dubbo(
        application=ApplicationConfig(name="err-server", metrics=True),
        protocols={protocol: ProtocolConfig(name=protocol, host="127.0.0.1", port=0)},
        env_prefix=None,
    )
    provider.export(GreeterImpl(), config=ServiceConfig(serialization="hessian2"))

    async with provider:
        [exported] = [url for url in provider.exported_urls if url.path == "com.example.Greeter"]
        consumer = Dubbo(
            application=ApplicationConfig(name="err-client", metrics=True),
            consumer=ConsumerConfig(
                references={
                    "com.example.Greeter": ReferenceConfig(
                        urls=(f"{protocol}://127.0.0.1:{exported.port}/com.example.Greeter",),
                        serialization="hessian2",
                    )
                },
            ),
            env_prefix=None,
        )
        greeter = consumer.refer(Greeter)

        async with consumer:
            with pytest.raises(RpcError):
                await greeter.fail("alice")

    provider_labels = {"application_name": "err-server", "interface": "com.example.Greeter", "method": "fail"}
    consumer_labels = {"application_name": "err-client", "interface": "com.example.Greeter", "method": "fail"}
    assert _point(otel_metrics, "dubbo_provider_requests_failed_total", **provider_labels).value == 1
    assert _point(otel_metrics, "dubbo_provider_requests_business_failed_total", **provider_labels).value == 1
    assert _point(otel_metrics, "dubbo_consumer_requests_failed_total", **consumer_labels).value == 1
    assert _point(otel_metrics, "dubbo_consumer_requests_business_failed_total", **consumer_labels).value == 1
