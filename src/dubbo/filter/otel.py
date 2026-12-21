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

"""OpenTelemetry distributed tracing and RPC metrics filters for Dubbo providers and consumers."""

from collections.abc import Awaitable, Callable, Mapping
from types import TracebackType
from typing import Any, Generic, Protocol, TypeVar

import anyio
import attrs
from multidict import MultiDict

from dubbo.constants import APPLICATION_KEY, GROUP_KEY, VERSION_KEY
from dubbo.exceptions import EndOfStream, RemoteError, RpcError, Status
from dubbo.filter.base import Filter
from dubbo.rpc.definition import RpcType
from dubbo.rpc.invocation import Invocation, Invoke, Result
from dubbo.rpc.stream import BidiStream, ClientStream, ServerStream
from dubbo.url import URL
from dubbo.utils import require_optional_dependency
from dubbo.utils.release import RELEASE

with require_optional_dependency("opentelemetry", extra="otel"):
    from opentelemetry import context as otel_context
    from opentelemetry import metrics, propagate, trace
    from opentelemetry.metrics import Counter
    from opentelemetry.propagators import textmap
    from opentelemetry.trace import Span, SpanKind, StatusCode

__all__ = [
    "OtelClientMetricsFilter",
    "OtelClientTraceFilter",
    "OtelServerMetricsFilter",
    "OtelServerTraceFilter",
]

_INSTRUMENTATION_NAME = "apache-dubbo"

_RPC_SYSTEM_KEY = "rpc.system"
_RPC_SYSTEM_DUBBO = "apache_dubbo"
_RPC_SERVICE_KEY = "rpc.service"
_RPC_METHOD_KEY = "rpc.method"
_DUBBO_GROUP_KEY = "dubbo.group"
_DUBBO_VERSION_KEY = "dubbo.version"
_NET_PEER_NAME_KEY = "net.peer.name"
_NET_PEER_PORT_KEY = "net.peer.port"

_METRIC_APPLICATION_NAME_KEY = "application_name"
_METRIC_INTERFACE_KEY = "interface"
_METRIC_METHOD_KEY = "method"
_METRIC_GROUP_KEY = "group"
_METRIC_VERSION_KEY = "version"
_RT_HISTOGRAM_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)

T_contra = TypeVar("T_contra", contravariant=True)
T_co = TypeVar("T_co", covariant=True)
R = TypeVar("R")


class _AttachmentGetter(textmap.Getter[Mapping[str, str | bytes]]):
    """Reads text attachments case-insensitively for OpenTelemetry context extraction."""

    def get(self, carrier: Mapping[str, str | bytes], key: str) -> list[str] | None:
        target = key.lower()
        values = [value for name, value in carrier.items() if name.lower() == target and isinstance(value, str)]
        return values or None

    def keys(self, carrier: Mapping[str, str | bytes]) -> list[str]:
        return list(dict.fromkeys(carrier.keys()))


class _AttachmentSetter(textmap.Setter[MultiDict[str | bytes]]):
    """Writes text attachments for OpenTelemetry context injection, replacing existing case-insensitive entries."""

    def set(self, carrier: MultiDict[str | bytes], key: str, value: str) -> None:
        target = key.lower()
        for existing in [name for name in carrier if name.lower() == target]:
            carrier.popall(existing, None)
        carrier[key] = value


_ATTACHMENT_GETTER = _AttachmentGetter()
_ATTACHMENT_SETTER = _AttachmentSetter()


class _OtelTraceFilter(Filter):
    """Shared setup for OpenTelemetry server and client tracing filters."""

    def __init__(self, url: URL) -> None:
        """Create a tracing filter configured from ``url``.

        Args:
            url: URL of the service or provider attempt this filter runs around.
        """
        attributes: dict[str, str | int] = {
            _RPC_SYSTEM_KEY: _RPC_SYSTEM_DUBBO,
            _RPC_SERVICE_KEY: url.path,
        }
        if group := url.parameters.get(GROUP_KEY):
            attributes[_DUBBO_GROUP_KEY] = group
        if version := url.parameters.get(VERSION_KEY):
            attributes[_DUBBO_VERSION_KEY] = version

        self._attributes = attributes
        self._tracer = trace.get_tracer(_INSTRUMENTATION_NAME, RELEASE)


class OtelServerTraceFilter(_OtelTraceFilter):
    """Traces calls served by a provider as OpenTelemetry ``SERVER`` spans.

    Extracts the parent trace context from incoming call attachments with the
    configured global OpenTelemetry ``TextMapPropagator``, runs the downstream
    filter chain and handler inside the new span context, and records call
    errors and cancellations on the span.
    """

    async def invoke(self, call_next: Invoke, invocation: Invocation) -> Result:
        """Trace one served call around ``call_next``.

        Args:
            call_next: Next invoker in the service filter chain.
            invocation: Incoming RPC invocation.

        Returns:
            The result returned by ``call_next``.
        """
        parent_context = propagate.get_global_textmap().extract(
            carrier=invocation.attachments, getter=_ATTACHMENT_GETTER
        )
        attributes = {**self._attributes, _RPC_METHOD_KEY: invocation.method}

        span = self._tracer.start_span(
            _span_name(invocation),
            context=parent_context,
            kind=SpanKind.SERVER,
            attributes=attributes,
        )
        token = otel_context.attach(trace.set_span_in_context(span, parent_context))
        try:
            result = await call_next(invocation)
        except anyio.get_cancelled_exc_class():
            _record_cancelled(span)
            raise
        except Exception as error:
            _record_error(span, error)
            raise
        else:
            if result.error is not None:
                _record_error(span, result.error)
            return result
        finally:
            otel_context.detach(token)
            span.end()


class OtelClientTraceFilter(_OtelTraceFilter):
    """Traces each outgoing provider attempt as an OpenTelemetry ``CLIENT`` span.

    Records ``net.peer.name`` and ``net.peer.port`` from the provider URL and
    injects the span context into an isolated copy of the outgoing attachments
    with the global OpenTelemetry ``TextMapPropagator``. For streaming calls,
    the span remains open until the returned stream's ``async with`` block
    exits; a returned stream that is never entered does not end its span.
    """

    def __init__(self, url: URL) -> None:
        """Create a client tracing filter for attempts to ``url``.

        Args:
            url: Provider URL this attempt filter runs around.
        """
        super().__init__(url)
        if url.host is not None:
            self._attributes[_NET_PEER_NAME_KEY] = url.host
        if url.port is not None:
            self._attributes[_NET_PEER_PORT_KEY] = url.port

    async def invoke(self, call_next: Invoke, invocation: Invocation) -> Result:
        """Trace one outgoing provider attempt around ``call_next``.

        Args:
            call_next: Next invoker in the attempt filter chain.
            invocation: Outgoing RPC invocation.

        Returns:
            The result returned by ``call_next``, wrapping the stream value of
            a started streaming call so the span ends when the stream exits.
        """
        attributes = {**self._attributes, _RPC_METHOD_KEY: invocation.method}

        span = self._tracer.start_span(
            _span_name(invocation),
            kind=SpanKind.CLIENT,
            attributes=attributes,
        )
        span_context = trace.set_span_in_context(span)
        attachments: MultiDict[str | bytes] = MultiDict(invocation.attachments)
        propagate.get_global_textmap().inject(carrier=attachments, context=span_context, setter=_ATTACHMENT_SETTER)
        traced = attrs.evolve(invocation, attachments=attachments)

        handed_off = False
        token = otel_context.attach(span_context)
        try:
            result = await call_next(traced)
        except anyio.get_cancelled_exc_class():
            _record_cancelled(span)
            raise
        except Exception as error:
            _record_error(span, error)
            raise
        else:
            if result.error is not None:
                _record_error(span, result.error)
                return result

            if invocation.definition.rpc_type is not RpcType.UNARY:
                wrapped = _wrap_stream(result.value, _SpanStreamRecorder(span))
                handed_off = True
                return attrs.evolve(result, value=wrapped)

            return result
        finally:
            otel_context.detach(token)
            if not handed_off:
                span.end()


class _OtelMetricsFilter(Filter):
    """Shared setup and recording for Dubbo OpenTelemetry RPC metrics filters.

    Emits the ``dubbo_{provider,consumer}_*`` series read by Dubbo Admin
    dashboards and shared with Dubbo Java and Dubbo Go through the global
    OpenTelemetry ``MeterProvider``.
    """

    def __init__(self, url: URL, side: str) -> None:
        """Create a metrics filter for ``side`` configured from ``url``.

        Args:
            url: URL of the service or provider attempt this filter runs around.
            side: Role prefix of the emitted metrics, ``"provider"`` or ``"consumer"``.
        """
        self._attributes: dict[str, str] = {
            _METRIC_APPLICATION_NAME_KEY: url.parameters.get(APPLICATION_KEY, ""),
            _METRIC_INTERFACE_KEY: url.path,
            _METRIC_GROUP_KEY: url.parameters.get(GROUP_KEY, ""),
            _METRIC_VERSION_KEY: url.parameters.get(VERSION_KEY, ""),
        }

        meter = metrics.get_meter(_INSTRUMENTATION_NAME, RELEASE)
        self._requests_total = meter.create_counter(
            f"dubbo_{side}_requests_total",
            description=f"Total number of {side} RPC requests.",
        )
        self._requests_processing = meter.create_up_down_counter(
            f"dubbo_{side}_requests_processing_total",
            description=f"Number of in-flight {side} RPC requests.",
        )
        self._requests_succeed = meter.create_counter(
            f"dubbo_{side}_requests_succeed_total",
            description=f"Total number of succeeded {side} RPC requests.",
        )
        self._requests_failed = meter.create_counter(
            f"dubbo_{side}_requests_failed_total",
            description=f"Total number of failed {side} RPC requests.",
        )
        self._requests_timeout = meter.create_counter(
            f"dubbo_{side}_requests_timeout_total",
            description=f"Total number of timed-out {side} RPC requests.",
        )
        self._requests_limit = meter.create_counter(
            f"dubbo_{side}_requests_limit_total",
            description=f"Total number of rate- or capacity-limited {side} RPC requests.",
        )
        self._requests_service_unavailable = meter.create_counter(
            f"dubbo_{side}_requests_failed_service_unavailable_total",
            description=f"Total number of service-unavailable {side} RPC requests.",
        )
        self._requests_business_failed = meter.create_counter(
            f"dubbo_{side}_requests_business_failed_total",
            description=f"Total number of business-failed {side} RPC requests.",
        )
        self._requests_unknown_failed = meter.create_counter(
            f"dubbo_{side}_requests_unknown_failed_total",
            description=f"Total number of unknown-failed {side} RPC requests.",
        )
        self._rt_histogram = meter.create_histogram(
            f"dubbo_{side}_rt_milliseconds_histogram",
            unit="s",
            description=f"Response time histogram of {side} RPC requests.",
            explicit_bucket_boundaries_advisory=_RT_HISTOGRAM_BUCKETS,
        )
        self._rt_last = meter.create_gauge(
            f"dubbo_{side}_rt_milliseconds_last",
            description=f"Last response time in milliseconds of {side} RPC requests.",
        )

    def _start(self, invocation: Invocation) -> tuple[dict[str, str], float]:
        attributes = {**self._attributes, _METRIC_METHOD_KEY: invocation.method}
        start = anyio.current_time()
        self._requests_total.add(1, attributes)
        self._requests_processing.add(1, attributes)
        return attributes, start

    def _finish(
        self,
        attributes: Mapping[str, str],
        start: float,
        *,
        succeeded: bool = False,
        error: Exception | None = None,
        cancelled: bool = False,
    ) -> None:
        elapsed = max(0.0, anyio.current_time() - start)
        self._requests_processing.add(-1, attributes)
        self._rt_histogram.record(elapsed, attributes)
        self._rt_last.set(elapsed * 1000.0, attributes)
        if succeeded:
            self._requests_succeed.add(1, attributes)
            return

        self._requests_failed.add(1, attributes)
        if cancelled or error is None:
            self._requests_unknown_failed.add(1, attributes)
            return
        self._failure_counter(error).add(1, attributes)

    def _failure_counter(self, error: Exception) -> Counter:
        if isinstance(error, RemoteError) or not isinstance(error, RpcError):
            return self._requests_business_failed
        if error.status is Status.DEADLINE_EXCEEDED:
            return self._requests_timeout
        if error.status is Status.RESOURCE_EXHAUSTED:
            return self._requests_limit
        if error.status is Status.UNAVAILABLE:
            return self._requests_service_unavailable
        return self._requests_unknown_failed


class OtelServerMetricsFilter(_OtelMetricsFilter):
    """Records ``dubbo_provider_*`` RPC metrics for calls served by a provider."""

    def __init__(self, url: URL) -> None:
        """Create a provider metrics filter configured from ``url``.

        Args:
            url: Service URL this filter runs around.
        """
        super().__init__(url, "provider")

    async def invoke(self, call_next: Invoke, invocation: Invocation) -> Result:
        """Record metrics for one served call around ``call_next``.

        Args:
            call_next: Next invoker in the service filter chain.
            invocation: Incoming RPC invocation.

        Returns:
            The result returned by ``call_next``.
        """
        attributes, start = self._start(invocation)
        succeeded = False
        error: Exception | None = None
        cancelled = False
        try:
            result = await call_next(invocation)
        except anyio.get_cancelled_exc_class():
            cancelled = True
            raise
        except Exception as exc:
            error = exc
            raise
        else:
            if result.error is None:
                succeeded = True
            else:
                error = result.error
            return result
        finally:
            self._finish(attributes, start, succeeded=succeeded, error=error, cancelled=cancelled)


class OtelClientMetricsFilter(_OtelMetricsFilter):
    """Records ``dubbo_consumer_*`` RPC metrics for each outgoing provider attempt.

    For streaming calls, the call stays in flight and its outcome and duration
    are recorded when the returned stream's ``async with`` block exits; a
    returned stream that is never entered does not finish its observation.
    """

    def __init__(self, url: URL) -> None:
        """Create a consumer metrics filter for attempts to ``url``.

        Args:
            url: Provider URL this attempt filter runs around.
        """
        super().__init__(url, "consumer")

    async def invoke(self, call_next: Invoke, invocation: Invocation) -> Result:
        """Record metrics for one outgoing provider attempt around ``call_next``.

        Args:
            call_next: Next invoker in the attempt filter chain.
            invocation: Outgoing RPC invocation.

        Returns:
            The result returned by ``call_next``, wrapping the stream value of
            a started streaming call so metrics settle when the stream exits.
        """
        attributes, start = self._start(invocation)
        succeeded = False
        error: Exception | None = None
        cancelled = False
        handed_off = False
        try:
            result = await call_next(invocation)
        except anyio.get_cancelled_exc_class():
            cancelled = True
            raise
        except Exception as exc:
            error = exc
            raise
        else:
            if result.error is not None:
                error = result.error
                return result

            if invocation.definition.rpc_type is not RpcType.UNARY:
                wrapped = _wrap_stream(result.value, _MetricsStreamRecorder(self, attributes, start))
                handed_off = True
                return attrs.evolve(result, value=wrapped)

            succeeded = True
            return result
        finally:
            if not handed_off:
                self._finish(attributes, start, succeeded=succeeded, error=error, cancelled=cancelled)


class _StreamRecorder(Protocol):
    """Lifecycle observer attached to a wrapped client stream."""

    def record_failure(self, *, error: Exception | None = None, cancelled: bool = False) -> None: ...

    def finish(self) -> None: ...


class _SpanStreamRecorder:
    """Forwards client stream failure and completion to an OpenTelemetry span."""

    def __init__(self, span: Span) -> None:
        self._span = span

    def record_failure(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        if cancelled:
            _record_cancelled(self._span)
        elif error is not None:
            _record_error(self._span, error)

    def finish(self) -> None:
        self._span.end()


class _MetricsStreamRecorder:
    """Forwards client stream failure and completion to an OpenTelemetry metrics filter."""

    def __init__(self, metrics_filter: _OtelMetricsFilter, attributes: Mapping[str, str], start: float) -> None:
        self._filter = metrics_filter
        self._attributes = attributes
        self._start = start
        self._error: Exception | None = None
        self._cancelled = False

    def record_failure(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        self._error = error
        self._cancelled = cancelled

    def finish(self) -> None:
        succeeded = not self._cancelled and self._error is None
        self._filter._finish(
            self._attributes,
            self._start,
            succeeded=succeeded,
            error=self._error,
            cancelled=self._cancelled,
        )


class _ObservedStreamBase(Generic[T_co]):
    """Finishes an OpenTelemetry observation when a client stream exits, fails or is cancelled."""

    def __init__(self, stream: Any, recorder: _StreamRecorder) -> None:
        self._stream = stream
        self._recorder = recorder
        self._failed = False

    @property
    def response_attachments(self) -> Mapping[str, str | bytes]:
        return self._stream.response_attachments

    async def receive(self) -> T_co:
        try:
            return await self._stream.receive()
        except EndOfStream:
            raise
        except anyio.get_cancelled_exc_class():
            self._record(cancelled=True)
            raise
        except Exception as error:
            self._record(error=error)
            raise

    async def __aenter__(self) -> Any:
        try:
            await self._stream.__aenter__()
        except anyio.get_cancelled_exc_class():
            self._finish(cancelled=True)
            raise
        except Exception as error:
            self._finish(error=error)
            raise

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        cancelled_cls = anyio.get_cancelled_exc_class()
        try:
            await self._stream.__aexit__(exc_type, exc, traceback)
        except cancelled_cls:
            self._finish(cancelled=True)
            raise
        except Exception as error:
            self._finish(error=error)
            raise
        else:
            if isinstance(exc, cancelled_cls):
                self._finish(cancelled=True)
            elif isinstance(exc, Exception):
                self._finish(error=exc)
            else:
                self._finish()

    async def _call(self, operation: Callable[[], Awaitable[R]]) -> R:
        try:
            return await operation()
        except anyio.get_cancelled_exc_class():
            self._record(cancelled=True)
            raise
        except Exception as error:
            self._record(error=error)
            raise

    def _record(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        if self._failed:
            return
        if cancelled:
            self._failed = True
            self._recorder.record_failure(cancelled=True)
        elif error is not None:
            self._failed = True
            self._recorder.record_failure(error=error)

    def _finish(self, *, error: Exception | None = None, cancelled: bool = False) -> None:
        self._record(error=error, cancelled=cancelled)
        self._recorder.finish()


class _ObservedSendStream(_ObservedStreamBase[T_co], Generic[T_contra, T_co]):
    """Adds observed ``send`` and ``end`` methods on top of `_ObservedStreamBase`."""

    async def send(self, message: T_contra) -> None:
        await self._call(lambda: self._stream.send(message))

    async def end(self) -> None:
        await self._call(self._stream.end)


class _ObservedServerStream(_ObservedStreamBase[T_co], ServerStream[T_co], Generic[T_co]):
    pass


class _ObservedClientStream(_ObservedSendStream[T_contra, T_co], ClientStream[T_contra, T_co]):
    pass


class _ObservedBidiStream(_ObservedSendStream[T_contra, T_co], BidiStream[T_contra, T_co]):
    pass


def _wrap_stream(
    stream: ServerStream[Any] | ClientStream[Any, Any] | BidiStream[Any, Any],
    recorder: _StreamRecorder,
) -> ServerStream[Any] | ClientStream[Any, Any] | BidiStream[Any, Any]:
    if isinstance(stream, BidiStream):
        return _ObservedBidiStream(stream, recorder)
    if isinstance(stream, ClientStream):
        return _ObservedClientStream(stream, recorder)
    return _ObservedServerStream(stream, recorder)


def _span_name(invocation: Invocation) -> str:
    return f"{invocation.interface}/{invocation.method}"


def _record_error(span: Span, error: Exception) -> None:
    span.record_exception(error)
    span.set_status(StatusCode.ERROR, str(error))


def _record_cancelled(span: Span) -> None:
    span.set_status(StatusCode.ERROR, "cancelled")
