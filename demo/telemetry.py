"""Optional OTLP trace export for the Nasiko workspace."""

import os

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


def enabled():
    return bool(os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))


def send_plan(instance, plan):
    protocol = os.getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"))
    if protocol == "grpc":
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    elif protocol == "http/protobuf":
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    else:
        raise ValueError(f"Unsupported OTLP traces protocol: {protocol}")

    resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", "diagrid-demo")})
    provider = TracerProvider(resource=resource, shutdown_on_exit=False)
    recorded = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(recorded))
    try:
        tracer = provider.get_tracer("migration.planner")
        with tracer.start_as_current_span("Choose revised migration plan") as span:
            span.set_attributes({
                "diagrid.workflow.instance_id": instance,
                "migration.destination": plan["destination"] or "none",
                "migration.reasons": plan["reasons"],
                "migration.rollback": plan["rollback"],
            })
        exporter = OTLPSpanExporter(timeout=5)
        try:
            result = exporter.export(recorded.get_finished_spans())
            if result != SpanExportResult.SUCCESS:
                raise RuntimeError("The trace collector did not accept the plan")
            return format(span.get_span_context().trace_id, "032x")
        finally:
            exporter.shutdown()
    finally:
        provider.shutdown()
