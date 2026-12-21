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

# The provider: serves Greeter over Triple with OpenTelemetry RPC metrics
# enabled on the application, exporting dubbo_provider_* metrics to the console.

import asyncio

from dubbo import Dubbo
from dubbo.config import ApplicationConfig, ProtocolConfig, ServiceConfig
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import ConsoleMetricExporter, PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource

from greeter import Greeter


class GreeterImpl(Greeter):
    async def greet(self, name: str) -> str:
        return f"Hello, {name}!"


def configure_metrics() -> MeterProvider:
    reader = PeriodicExportingMetricReader(ConsoleMetricExporter(), export_interval_millis=5000)
    provider = MeterProvider(
        resource=Resource.create({"service.name": "metrics-server"}),
        metric_readers=[reader],
    )
    metrics.set_meter_provider(provider)
    return provider


async def main() -> None:
    meter_provider = configure_metrics()
    app = Dubbo(
        application=ApplicationConfig(name="metrics-server", metrics=True),
        protocols={"tri": ProtocolConfig(port=50051)},
    )
    app.export(GreeterImpl(), config=ServiceConfig(serialization="hessian2"))

    try:
        async with app:
            print("Serving on port 50051; press Ctrl+C to stop")
            await app.serve_forever()
    finally:
        meter_provider.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
