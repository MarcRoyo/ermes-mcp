"""Export storage operations as OpenTelemetry spans."""

import asyncio
import os

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import StatusCode


def _create_tracer() -> trace.Tracer:
    if not (os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")):
        return trace.NoOpTracer()

    provider = TracerProvider(resource=Resource.create({
        "service.name": os.getenv("OTEL_SERVICE_NAME") or "ermes-mcp",
    }))
    provider.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(timeout=2),
        max_queue_size=512,
        max_export_batch_size=64,
        schedule_delay_millis=1000,
    ))
    return provider.get_tracer(__name__)


_tracer = _create_tracer()


async def trace_write(operation, /, *args, **kwargs):
    def run():
        name = f"mcp.write.{operation.__name__.lstrip('_')}"
        # Error messages and stack traces can contain the data being written.
        with _tracer.start_as_current_span(
            name, record_exception=False, set_status_on_exception=False
        ) as span:
            try:
                result = operation(*args, **kwargs)
            except Exception:
                span.set_status(StatusCode.ERROR)
                raise
            span.set_status(StatusCode.OK)
            return result

    return await asyncio.to_thread(run)
