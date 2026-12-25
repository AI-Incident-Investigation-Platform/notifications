import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from aiip_kit.outbox.relay import OutboxRelay
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine

from src.api import router
from src.api.errors import ApiErrorHandler
from src.api.health.router import router as health_router
from src.core.config import cfg
from src.core.config.config import Config
from src.core.di import providers
from src.core.lifecycle.workers import BackgroundWorkers
from src.core.logging import setup_logging
from src.core.metrics import MetricsMiddleware
from src.core.middleware import RequestLoggingMiddleware
from src.core.tracing import instrument_app, shutdown_tracing, trace_resources
from src.worker.consumer import consume_events
from src.worker.delivery import run_delivery

container = make_async_container(*providers)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    container: AsyncContainer = app.state.dishka_container
    try:
        config = await container.get(Config)
        config.check_required()
        setup_logging(config.logging.level)
        engine = await container.get(AsyncEngine)
        relay = await container.get(OutboxRelay)
        with trace_resources(app, engine):
            async with consume_events(config, container):
                workers = BackgroundWorkers(
                    config.service.worker_shutdown_timeout, config.service.worker_cancel_timeout
                )
                try:
                    delivery_wake = asyncio.Event()
                    workers.start(
                        "outbox-relay",
                        relay.run(
                            workers.stop,
                            config.database.async_database_url,
                            channels={"deliveries": delivery_wake},
                        ),
                    )
                    workers.start("delivery", run_delivery(container, workers.stop, delivery_wake))
                    yield
                finally:
                    await workers.close()
    finally:
        try:
            await container.close()
        finally:
            shutdown_tracing(app)


app = FastAPI(title="AIIP Notifications", version=cfg.service.version, lifespan=lifespan)
setup_dishka(container, app)
app.add_middleware(RequestLoggingMiddleware)
app.add_middleware(MetricsMiddleware)
app.include_router(health_router)
app.include_router(router)
ApiErrorHandler.register(app)
instrument_app(app)


def main() -> None:
    uvicorn.run(
        "src.main:app",
        lifespan="on",
        host=cfg.service.bind_host,
        port=cfg.service.port,
        log_config=None,
        workers=1,
    )


if __name__ == "__main__":
    main()
