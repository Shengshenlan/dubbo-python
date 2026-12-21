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

# The consumer: calls Greeter with OpenTelemetry RPC metrics enabled on the
# application and flushes dubbo_consumer_* metrics to the console on exit.

import asyncio

from dubbo import Dubbo
from dubbo.config import ApplicationConfig, ReferenceConfig
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import ConsoleMetricExporter, PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource

from greeter import Greeter


def configure_metrics() -> MeterProvider:
    reader = PeriodicExportingMetricReader(ConsoleMetricExporter(), export_interval_millis=60_000)
    provider = MeterProvider(
        resource=Resource.create({"service.name": "metrics-client"}),
        metric_readers=[reader],
    )
    metrics.set_meter_provider(provider)
    return provider


async def main() -> None:
    meter_provider = configure_metrics()
    app = Dubbo(application=ApplicationConfig(name="metrics-client", metrics=True))
    greeter = app.refer(
        Greeter,
        url="tri://127.0.0.1:50051",
        config=ReferenceConfig(serialization="hessian2"),
    )

    try:
        async with app:
            print(await greeter.greet("Dubbo"))
    finally:
        meter_provider.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
