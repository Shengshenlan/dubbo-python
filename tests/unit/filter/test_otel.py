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

from collections.abc import Iterator, Mapping
from types import TracebackType
from typing import Any

import anyio
import pytest
from multidict import MultiDict
from opentelemetry import baggage, metrics, propagate, trace
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from dubbo import EndOfStream, Invocation, Method, RemoteError, Result, RpcError, Status
from dubbo.extension import extensions
from dubbo.filter import Filter
from dubbo.filter.otel import (
    OtelClientMetricsFilter,
    OtelClientTraceFilter,
    OtelServerMetricsFilter,
    OtelServerTraceFilter,
)
from dubbo.rpc.definition import Parameter, RpcType
from dubbo.rpc.stream import BidiStream, ClientStream, ServerStream

pytestmark = pytest.mark.anyio


@pytest.fixture
def exporter(monkeypatch: pytest.MonkeyPatch) -> InMemorySpanExporter:
    memory = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(memory))
    propagator = CompositePropagator([TraceContextTextMapPropagator(), W3CBaggagePropagator()])
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
    monkeypatch.setattr(propagate, "get_global_textmap", lambda: propagator)
    return memory


def _stream_invocation(rpc_type: RpcType, method: str = "stream") -> Invocation:
    return Invocation(
        interface="com.example.UserService",
        method=method,
        definition=Method(name=method, request=(Parameter(name="request", type=str),), response=str, rpc_type=rpc_type),
    )


class _FakeStreamBase:
    def __init__(
        self,
        items: list[str] | None = None,
        *,
        response: str = "ok",
        fail_enter: Exception | None = None,
        fail_send: Exception | None = None,
        fail_end: Exception | None = None,
        fail_receive: Exception | None = None,
    ) -> None:
        self.sent: list[str] = []
        self.ended = False
        self.closed = False
        self._items = iter(items or [])
        self._response = response
        self._fail_enter = fail_enter
        self._fail_send = fail_send
        self._fail_end = fail_end
        self._fail_receive = fail_receive

    @property
    def response_attachments(self) -> Mapping[str, str | bytes]:
        return {}

    async def __aenter__(self):
        if self._fail_enter is not None:
            raise self._fail_enter
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.closed = True

    async def send(self, message: str) -> None:
        if self._fail_send is not None:
            raise self._fail_send
        self.sent.append(message)

    async def end(self) -> None:
        if self._fail_end is not None:
            raise self._fail_end
        self.ended = True

    async def receive(self) -> str:
        if self._fail_receive is not None:
            raise self._fail_receive
        try:
            return next(self._items)
        except StopIteration:
            raise EndOfStream from None


class _FakeServerStream(_FakeStreamBase, ServerStream[str]):
    pass


class _FakeClientStream(_FakeStreamBase, ClientStream[str, str]):
    async def receive(self) -> str:
        if self._fail_receive is not None:
            raise self._fail_receive
        return self._response


class _FakeBidiStream(_FakeStreamBase, BidiStream[str, str]):
    pass


@pytest.fixture
def metric_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(metrics, "get_meter", provider.get_meter)
    yield reader
    provider.shutdown()


def _metrics_snapshot(reader: InMemoryMetricReader) -> dict[str, tuple[str, list[tuple[dict[str, Any], Any]]]]:
    data = reader.get_metrics_data()
    if data is None:
        return {}
    result: dict[str, tuple[str, list[tuple[dict[str, Any], Any]]]] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                points = [(dict(point.attributes or {}), point) for point in metric.data.data_points]
                result[metric.name] = (metric.unit, points)
    return result


def test_otel_filters_are_registered_as_filter_entry_points() -> None:
    assert extensions.get(Filter, "otel-client-metrics") is OtelClientMetricsFilter
    assert extensions.get(Filter, "otel-client-trace") is OtelClientTraceFilter
    assert extensions.get(Filter, "otel-server-metrics") is OtelServerMetricsFilter
    assert extensions.get(Filter, "otel-server-trace") is OtelServerTraceFilter


async def test_client_filter_records_attributes_and_injects_traceparent_without_mutating_input(
    url, ending, call, exporter
) -> None:
    target = url.update_parameters({"group": "g", "version": "1.0"})
    filter_ = OtelClientTraceFilter(target)
    invocation = call(custom="keep")
    end = ending(Result(value="u"))

    result = await filter_.invoke(end.invoke, invocation)

    assert result == Result(value="u")
    assert "traceparent" not in invocation.attachments
    [forwarded] = end.calls
    assert forwarded.attachments["custom"] == "keep"
    [span] = exporter.get_finished_spans()
    assert span.name == "com.example.UserService/getUser"
    assert span.kind is SpanKind.CLIENT
    assert span.status.status_code is StatusCode.UNSET
    assert dict(span.attributes or {}) == {
        "rpc.system": "apache_dubbo",
        "rpc.service": "com.example.UserService",
        "rpc.method": "getUser",
        "dubbo.group": "g",
        "dubbo.version": "1.0",
        "net.peer.name": "127.0.0.1",
        "net.peer.port": 50051,
    }
    traceparent = forwarded.attachments["traceparent"]
    assert isinstance(traceparent, str)
    assert f"{span.context.trace_id:032x}-{span.context.span_id:016x}" in traceparent


async def test_client_filter_replaces_traceparent_case_insensitively_and_keeps_unset_baggage(
    url, ending, call, exporter
) -> None:
    filter_ = OtelClientTraceFilter(url)
    invocation = call(
        Traceparent="00-11111111111111111111111111111111-2222222222222222-01",
        baggage="tenant=manual",
        keep="yes",
    )
    end = ending(Result(value="ok"))

    await filter_.invoke(end.invoke, invocation)

    [forwarded] = end.calls
    assert isinstance(forwarded.attachments, MultiDict)
    assert forwarded.attachments.getall("traceparent") == [forwarded.attachments["traceparent"]]
    assert "Traceparent" not in forwarded.attachments
    assert forwarded.attachments["baggage"] == "tenant=manual"
    assert forwarded.attachments["keep"] == "yes"
    [span] = exporter.get_finished_spans()
    assert f"{span.context.trace_id:032x}" in str(forwarded.attachments["traceparent"])


async def test_server_filter_extracts_parent_context_tracestate_and_baggage(url, call, exporter) -> None:
    target = url.update_parameters({"group": "prod", "version": "2.0"})
    server_filter = OtelServerTraceFilter(target)
    parent_trace_id = "0af7651916cd43dd8448eb211c80319c"
    parent_span_id = "b7ad6b7169203331"
    invocation = call(
        Traceparent=f"00-{parent_trace_id}-{parent_span_id}-01",
        Tracestate="vendor=v1",
        Baggage="tenant=acme",
        **{"traceparent-bin": b"\x01\x02"},
    )
    seen_inside: list[tuple[int, int, str | None, object]] = []

    async def handler(_: Invocation) -> Result:
        current = trace.get_current_span().get_span_context()
        seen_inside.append(
            (current.trace_id, current.span_id, current.trace_state.get("vendor"), baggage.get_baggage("tenant"))
        )
        return Result(value="ok")

    result = await server_filter.invoke(handler, invocation)

    assert result == Result(value="ok")
    [span] = exporter.get_finished_spans()
    assert span.name == "com.example.UserService/getUser"
    assert span.kind is SpanKind.SERVER
    assert span.parent is not None
    assert f"{span.context.trace_id:032x}" == parent_trace_id
    assert f"{span.parent.span_id:016x}" == parent_span_id
    assert seen_inside == [(span.context.trace_id, span.context.span_id, "v1", "acme")]
    assert dict(span.attributes or {}) == {
        "rpc.system": "apache_dubbo",
        "rpc.service": "com.example.UserService",
        "rpc.method": "getUser",
        "dubbo.group": "prod",
        "dubbo.version": "2.0",
    }


async def test_server_filter_starts_a_root_span_when_no_parent_header_arrives(url, call, exporter) -> None:
    server_filter = OtelServerTraceFilter(url)

    async def handler(_: Invocation) -> Result:
        return Result(value="ok")

    await server_filter.invoke(handler, call(**{"raw-bin": b"\x00\xff"}))

    [span] = exporter.get_finished_spans()
    assert span.parent is None
    assert span.kind is SpanKind.SERVER


@pytest.mark.parametrize(
    ("filter_cls", "expected_kind"),
    [(OtelClientTraceFilter, SpanKind.CLIENT), (OtelServerTraceFilter, SpanKind.SERVER)],
    ids=["client", "server"],
)
@pytest.mark.parametrize(
    "error",
    [RpcError(Status.NOT_FOUND, "missing"), RuntimeError("boom")],
    ids=["rpc-error", "plain-exception"],
)
async def test_filters_record_result_errors_on_the_span(
    filter_cls, expected_kind, error, url, ending, call, exporter
) -> None:
    filter_ = filter_cls(url)

    result = await filter_.invoke(ending(Result(error=error)).invoke, call())

    assert result.error is error
    [span] = exporter.get_finished_spans()
    assert span.kind is expected_kind
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


@pytest.mark.parametrize("filter_cls", [OtelClientTraceFilter, OtelServerTraceFilter], ids=["client", "server"])
async def test_filters_record_raised_exceptions_and_re_raise(filter_cls, url, call, exporter) -> None:
    filter_ = filter_cls(url)

    async def failing(_: Invocation) -> Result:
        raise OSError("broken pipe")

    with pytest.raises(OSError, match="broken pipe"):
        await filter_.invoke(failing, call())

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


@pytest.mark.parametrize("filter_cls", [OtelClientTraceFilter, OtelServerTraceFilter], ids=["client", "server"])
async def test_filters_record_cancelled_calls_and_end_the_span(filter_cls, url, call, exporter) -> None:
    filter_ = filter_cls(url)

    async def cancelling(_: Invocation) -> Result:
        scope.cancel()
        await anyio.sleep_forever()
        return Result()

    with anyio.CancelScope() as scope:
        await filter_.invoke(cancelling, call())

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description == "cancelled"


async def test_client_filter_keeps_server_stream_span_open_until_stream_exits(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeServerStream(["a", "b"])
    inv = _stream_invocation(RpcType.SERVER_STREAM, "watch")

    result = await filter_.invoke(ending(Result(value=fake)).invoke, inv)

    assert isinstance(result.value, ServerStream)
    assert exporter.get_finished_spans() == ()
    assert trace.get_current_span() is trace.INVALID_SPAN

    async with result.value as stream:
        assert stream.response_attachments == {}
        received = [item async for item in stream]

    assert received == ["a", "b"]
    assert fake.closed is True
    [span] = exporter.get_finished_spans()
    assert span.name == "com.example.UserService/watch"
    assert span.status.status_code is StatusCode.UNSET


async def test_client_filter_tracks_client_stream_to_completion(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeClientStream(response="sum=3")

    result = await filter_.invoke(
        ending(Result(value=fake)).invoke, _stream_invocation(RpcType.CLIENT_STREAM, "upload")
    )
    assert isinstance(result.value, ClientStream)
    async with result.value as stream:
        await stream.send("1")
        await stream.end()
        reply = await stream.receive()

    assert (reply, fake.sent, fake.ended, fake.closed) == ("sum=3", ["1"], True, True)
    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.UNSET


async def test_client_filter_records_bidi_stream_receive_error(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeBidiStream([], fail_receive=RpcError(Status.INTERNAL, "stream broken"))

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.BIDI_STREAM, "chat"))
    assert isinstance(result.value, BidiStream)
    async with result.value as stream:
        await stream.send("hi")
        await stream.end()
        with pytest.raises(RpcError, match="stream broken"):
            await stream.receive()

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


@pytest.mark.parametrize(
    ("rpc_type", "stream_factory", "action", "expected_message"),
    [
        (
            RpcType.CLIENT_STREAM,
            lambda: _FakeClientStream(fail_send=RpcError(Status.RESOURCE_EXHAUSTED, "full")),
            "send",
            "full",
        ),
        (
            RpcType.BIDI_STREAM,
            lambda: _FakeBidiStream([], fail_end=RpcError(Status.ABORTED, "aborted")),
            "end",
            "aborted",
        ),
    ],
    ids=["client-send", "bidi-end"],
)
async def test_client_stream_records_send_and_end_errors(
    rpc_type, stream_factory, action, expected_message, url, ending, exporter
) -> None:
    filter_ = OtelClientTraceFilter(url)

    result = await filter_.invoke(ending(Result(value=stream_factory())).invoke, _stream_invocation(rpc_type))
    async with result.value as stream:
        with pytest.raises(RpcError, match=expected_message):
            await (stream.send("chunk") if action == "send" else stream.end())

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


async def test_client_stream_ends_span_if_enter_raises(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeServerStream(fail_enter=RuntimeError("open failed"))

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch"))
    with pytest.raises(RuntimeError, match="open failed"):
        async with result.value:
            pass

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


async def test_client_stream_records_body_exception_on_exit(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeServerStream(["a"])

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch"))
    with pytest.raises(ValueError, match="caller aborted"):
        async with result.value:
            raise ValueError("caller aborted")

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert [event.name for event in span.events] == ["exception"]


async def test_client_stream_records_cancellation_on_exit(url, ending, exporter) -> None:
    filter_ = OtelClientTraceFilter(url)
    fake = _FakeServerStream(["a"])

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch"))
    with anyio.CancelScope() as scope:
        async with result.value:
            scope.cancel()
            await anyio.sleep_forever()

    [span] = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description == "cancelled"


@pytest.mark.parametrize(
    ("filter_cls", "side"),
    [(OtelServerMetricsFilter, "provider"), (OtelClientMetricsFilter, "consumer")],
    ids=["provider", "consumer"],
)
async def test_metrics_filter_records_success_labels_and_exact_duration(
    filter_cls, side, url, call, metric_reader
) -> None:
    configured = url.update_parameters({"application": "demo-app", "group": "g", "version": "1.0"})
    filter_ = filter_cls(configured)

    async def slow_next(invocation: Invocation) -> Result:
        await anyio.sleep(0.25)
        return Result(value="ok")

    result = await filter_.invoke(slow_next, call())

    assert result == Result(value="ok")
    expected_labels = {
        "application_name": "demo-app",
        "interface": "com.example.UserService",
        "method": "getUser",
        "group": "g",
        "version": "1.0",
    }
    snap = _metrics_snapshot(metric_reader)
    assert snap[f"dubbo_{side}_requests_total"][1][0][0] == expected_labels
    assert snap[f"dubbo_{side}_requests_total"][1][0][1].value == 1
    assert snap[f"dubbo_{side}_requests_succeed_total"][1][0][1].value == 1
    assert snap[f"dubbo_{side}_requests_processing_total"][1][0][1].value == 0
    assert f"dubbo_{side}_requests_failed_total" not in snap

    hist_unit, [(_, hist_dp)] = snap[f"dubbo_{side}_rt_milliseconds_histogram"]
    assert hist_unit == "s"
    assert hist_dp.count == 1
    assert hist_dp.sum == pytest.approx(0.25)
    assert tuple(hist_dp.explicit_bounds) == (
        0.005,
        0.01,
        0.025,
        0.05,
        0.075,
        0.1,
        0.25,
        0.5,
        0.75,
        1.0,
        2.5,
        5.0,
        7.5,
        10.0,
    )

    last_unit, [(_, last_dp)] = snap[f"dubbo_{side}_rt_milliseconds_last"]
    assert last_unit == ""
    assert last_dp.value == pytest.approx(250.0)


@pytest.mark.parametrize(
    ("filter_cls", "side"),
    [(OtelServerMetricsFilter, "provider"), (OtelClientMetricsFilter, "consumer")],
    ids=["provider", "consumer"],
)
async def test_metrics_filter_defaults_missing_optional_labels_to_empty_strings(
    filter_cls, side, url, ending, call, metric_reader
) -> None:
    bare = url.replace(parameters={})
    filter_ = filter_cls(bare)

    await filter_.invoke(ending(Result(value="ok")).invoke, call())

    snap = _metrics_snapshot(metric_reader)
    labels = snap[f"dubbo_{side}_requests_total"][1][0][0]
    assert labels == {
        "application_name": "",
        "interface": "com.example.UserService",
        "method": "getUser",
        "group": "",
        "version": "",
    }


@pytest.mark.parametrize(
    ("filter_cls", "side"),
    [(OtelServerMetricsFilter, "provider"), (OtelClientMetricsFilter, "consumer")],
    ids=["provider", "consumer"],
)
async def test_metrics_filter_tracks_in_flight_processing_count(filter_cls, side, url, call, metric_reader) -> None:
    filter_ = filter_cls(url)
    started = anyio.Event()
    release = anyio.Event()

    async def blocked(invocation: Invocation) -> Result:
        started.set()
        await release.wait()
        return Result(value="ok")

    async with anyio.create_task_group() as group:
        group.start_soon(filter_.invoke, blocked, call())
        await started.wait()

        in_flight = _metrics_snapshot(metric_reader)
        assert in_flight[f"dubbo_{side}_requests_total"][1][0][1].value == 1
        assert in_flight[f"dubbo_{side}_requests_processing_total"][1][0][1].value == 1
        assert f"dubbo_{side}_requests_succeed_total" not in in_flight

        release.set()

    finished = _metrics_snapshot(metric_reader)
    assert finished[f"dubbo_{side}_requests_processing_total"][1][0][1].value == 0
    assert finished[f"dubbo_{side}_requests_succeed_total"][1][0][1].value == 1


@pytest.mark.parametrize(
    ("error", "expected_suffix"),
    [
        (RpcError(Status.DEADLINE_EXCEEDED, "timed out"), "requests_timeout_total"),
        (RpcError(Status.RESOURCE_EXHAUSTED, "queue full"), "requests_limit_total"),
        (RpcError(Status.UNAVAILABLE, "overloaded"), "requests_failed_service_unavailable_total"),
        (RemoteError("com.example.BizException", "bad state"), "requests_business_failed_total"),
        (ValueError("bad input"), "requests_business_failed_total"),
        (RpcError(Status.PERMISSION_DENIED, "no token"), "requests_unknown_failed_total"),
    ],
    ids=["timeout", "limit", "unavailable", "remote-error", "plain-exception", "other-rpc-status"],
)
@pytest.mark.parametrize("via_raise", [False, True], ids=["result-error", "raised"])
async def test_metrics_filter_classifies_failures(
    error, expected_suffix, via_raise, url, ending, call, metric_reader
) -> None:
    filter_ = OtelServerMetricsFilter(url)

    async def failing(invocation: Invocation) -> Result:
        raise error

    if via_raise:
        with pytest.raises(type(error)):
            await filter_.invoke(failing, call())
    else:
        result = await filter_.invoke(ending(Result(error=error)).invoke, call())
        assert result.error is error

    snap = _metrics_snapshot(metric_reader)
    assert snap["dubbo_provider_requests_total"][1][0][1].value == 1
    assert snap["dubbo_provider_requests_failed_total"][1][0][1].value == 1
    assert snap[f"dubbo_provider_{expected_suffix}"][1][0][1].value == 1
    assert snap["dubbo_provider_requests_processing_total"][1][0][1].value == 0
    assert "dubbo_provider_requests_succeed_total" not in snap


@pytest.mark.parametrize(
    ("filter_cls", "side"),
    [(OtelServerMetricsFilter, "provider"), (OtelClientMetricsFilter, "consumer")],
    ids=["provider", "consumer"],
)
async def test_metrics_filter_records_cancellation_as_unknown_failure(
    filter_cls, side, url, call, metric_reader
) -> None:
    filter_ = filter_cls(url)

    async def hang(invocation: Invocation) -> Result:
        await anyio.sleep_forever()
        return Result()

    with anyio.CancelScope() as scope:

        async def run() -> None:
            await filter_.invoke(hang, call())

        async with anyio.create_task_group() as group:
            group.start_soon(run)
            await anyio.sleep(0.05)
            scope.cancel()

    snap = _metrics_snapshot(metric_reader)
    assert snap[f"dubbo_{side}_requests_total"][1][0][1].value == 1
    assert snap[f"dubbo_{side}_requests_failed_total"][1][0][1].value == 1
    assert snap[f"dubbo_{side}_requests_unknown_failed_total"][1][0][1].value == 1
    assert snap[f"dubbo_{side}_requests_processing_total"][1][0][1].value == 0


@pytest.mark.parametrize(
    ("rpc_type", "stream_factory"),
    [
        (RpcType.SERVER_STREAM, lambda: _FakeServerStream(["a", "b"])),
        (RpcType.CLIENT_STREAM, lambda: _FakeClientStream(response="done")),
        (RpcType.BIDI_STREAM, lambda: _FakeBidiStream(["reply"])),
    ],
    ids=["server-stream", "client-stream", "bidi-stream"],
)
async def test_client_metrics_filter_keeps_stream_in_flight_until_exit(
    rpc_type, stream_factory, url, ending, metric_reader
) -> None:
    filter_ = OtelClientMetricsFilter(url)
    invocation = _stream_invocation(rpc_type, "stream")

    result = await filter_.invoke(ending(Result(value=stream_factory())).invoke, invocation)

    during_open = _metrics_snapshot(metric_reader)
    assert during_open["dubbo_consumer_requests_total"][1][0][1].value == 1
    assert during_open["dubbo_consumer_requests_processing_total"][1][0][1].value == 1
    assert "dubbo_consumer_requests_succeed_total" not in during_open
    assert "dubbo_consumer_rt_milliseconds_histogram" not in during_open

    async with result.value as stream:
        await anyio.sleep(0.15)
        if isinstance(stream, (ClientStream, BidiStream)):
            await stream.send("hello")
            await stream.end()
        assert await stream.receive() in {"a", "done", "reply"}

    after_exit = _metrics_snapshot(metric_reader)
    assert after_exit["dubbo_consumer_requests_processing_total"][1][0][1].value == 0
    assert after_exit["dubbo_consumer_requests_succeed_total"][1][0][1].value == 1
    assert after_exit["dubbo_consumer_rt_milliseconds_histogram"][1][0][1].sum == pytest.approx(0.15)
    assert after_exit["dubbo_consumer_rt_milliseconds_last"][1][0][1].value == pytest.approx(150.0)


async def test_client_metrics_filter_records_stream_receive_failure_on_exit(url, ending, metric_reader) -> None:
    filter_ = OtelClientMetricsFilter(url)
    fake = _FakeServerStream(fail_receive=RpcError(Status.DEADLINE_EXCEEDED, "stream timeout"))

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch"))
    async with result.value as stream:
        with pytest.raises(RpcError, match="stream timeout"):
            await stream.receive()

    snap = _metrics_snapshot(metric_reader)
    assert snap["dubbo_consumer_requests_processing_total"][1][0][1].value == 0
    assert snap["dubbo_consumer_requests_failed_total"][1][0][1].value == 1
    assert snap["dubbo_consumer_requests_timeout_total"][1][0][1].value == 1
    assert "dubbo_consumer_requests_succeed_total" not in snap


async def test_client_metrics_filter_settles_stream_if_enter_raises(url, ending, metric_reader) -> None:
    filter_ = OtelClientMetricsFilter(url)
    fake = _FakeServerStream(fail_enter=RpcError(Status.UNAVAILABLE, "closed"))

    result = await filter_.invoke(ending(Result(value=fake)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch"))
    with pytest.raises(RpcError, match="closed"):
        async with result.value:
            pass

    snap = _metrics_snapshot(metric_reader)
    assert snap["dubbo_consumer_requests_processing_total"][1][0][1].value == 0
    assert snap["dubbo_consumer_requests_failed_total"][1][0][1].value == 1
    assert snap["dubbo_consumer_requests_failed_service_unavailable_total"][1][0][1].value == 1


async def test_client_metrics_filter_settles_immediately_when_stream_call_returns_error(
    url, ending, metric_reader
) -> None:
    filter_ = OtelClientMetricsFilter(url)
    error = RpcError(Status.UNAVAILABLE, "no provider")

    result = await filter_.invoke(
        ending(Result(error=error)).invoke, _stream_invocation(RpcType.SERVER_STREAM, "watch")
    )

    assert result.error is error
    snap = _metrics_snapshot(metric_reader)
    assert snap["dubbo_consumer_requests_processing_total"][1][0][1].value == 0
    assert snap["dubbo_consumer_requests_failed_total"][1][0][1].value == 1
    assert snap["dubbo_consumer_requests_failed_service_unavailable_total"][1][0][1].value == 1
