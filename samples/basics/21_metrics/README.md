# RPC metrics with OpenTelemetry

Setting `ApplicationConfig(metrics=True)` with the `otel` extra records Dubbo
RPC metrics (`dubbo_provider_*` and `dubbo_consumer_*`) through the
OpenTelemetry Metrics API so Python applications show up alongside Java and Go
services in Dubbo Admin dashboards.

## What you will learn

- how to turn on OpenTelemetry RPC metrics for a provider and a consumer with
  `ApplicationConfig(metrics=True)`;
- which `dubbo_provider_*` and `dubbo_consumer_*` series and labels are
  recorded for every served call and outgoing provider attempt.

## Before you start

Install the `otel` extra together with an OpenTelemetry SDK (such as
`opentelemetry-sdk`):

```console
$ pip install "apache-dubbo[otel]" opentelemetry-sdk
```

## Run it

From this directory, start the server:

```console
$ python server.py
Serving on port 50051; press Ctrl+C to stop
```

In another terminal, run the client:

```console
$ python client.py
Hello, Dubbo!
{
    "resource_metrics": [
        {
            "scope_metrics": [
                {
                    "scope": {
                        "name": "apache-dubbo",
                        "version": "..."
                    },
                    "metrics": [
                        {
                            "name": "dubbo_consumer_requests_total",
                            "data": {
                                "data_points": [
                                    {
                                        "attributes": {
                                            "application_name": "metrics-client",
                                            "interface": "org.apache.dubbo.samples.Greeter",
                                            "group": "",
                                            "version": "",
                                            "method": "greet"
                                        },
                                        "value": 1
                                    }
                                ]
                            }
                        },
                        ...
                    ]
                }
            ]
        }
    ]
}
```

The server exports matching `dubbo_provider_*` metrics (`dubbo_provider_requests_total`,
`dubbo_provider_requests_succeed_total`, `dubbo_provider_requests_processing_total`,
`dubbo_provider_rt_milliseconds_histogram`, and `dubbo_provider_rt_milliseconds_last`)
periodically and when stopped with Ctrl+C.

## How it works

- `ApplicationConfig(metrics=True)` adds `otel-server-metrics` to every
  exported service (right inside `tracing` and before `accesslog`, `auth`,
  `token`, `tps`, `threads`, and `executes`, so refused calls are counted too)
  and `otel-client-metrics` to every outgoing provider attempt.
- The application configures the OpenTelemetry SDK itself; Dubbo never sets the
  global `MeterProvider`.
- This sample uses `ConsoleMetricExporter` so metrics print to stdout. In
  production, use an OTLP exporter (`opentelemetry-exporter-otlp`) or
  Prometheus reader (`opentelemetry-exporter-prometheus`) so Dubbo Admin
  dashboards can scrape the `dubbo_{provider,consumer}_*` series.
