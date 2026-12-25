from collections.abc import Iterator
from contextlib import contextmanager

from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, SERVICE_VERSION, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from sqlalchemy.ext.asyncio import AsyncEngine

from src.core.config import cfg


def instrument_app(app: FastAPI) -> None:
    if not cfg.tracing.enabled:
        return
    if not cfg.tracing.otlp_endpoint:
        raise ValueError("tracing.otlp_endpoint is required when tracing is enabled")
    provider = TracerProvider(
        resource=Resource.create(
            {SERVICE_NAME: "notifications", SERVICE_VERSION: cfg.service.version}
        )
    )
    provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(endpoint=f"{cfg.tracing.otlp_endpoint.rstrip('/')}/v1/traces")
        )
    )
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=provider,
        excluded_urls="/health,/ready,/metrics",
        exclude_spans=["receive", "send"],
    )
    app.state.tracer_provider = provider


@contextmanager
def trace_resources(app: FastAPI, engine: AsyncEngine) -> Iterator[None]:
    provider: TracerProvider | None = getattr(app.state, "tracer_provider", None)
    if provider is None:
        yield
        return
    trace.set_tracer_provider(provider)
    sqlalchemy = SQLAlchemyInstrumentor()
    redis = RedisInstrumentor()
    httpx = HTTPXClientInstrumentor()
    sqlalchemy.instrument(engine=engine.sync_engine, tracer_provider=provider)
    redis.instrument(tracer_provider=provider)
    httpx.instrument(tracer_provider=provider)
    try:
        yield
    finally:
        httpx.uninstrument()
        redis.uninstrument()
        sqlalchemy.uninstrument()


def shutdown_tracing(app: FastAPI) -> None:
    provider: TracerProvider | None = getattr(app.state, "tracer_provider", None)
    if provider is not None:
        provider.shutdown()
