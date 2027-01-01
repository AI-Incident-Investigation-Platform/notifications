from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from time import perf_counter

import aio_pika
from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from dishka import AsyncContainer
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.core.config.config import Config
from src.core.db.errors import PostgresConnectionRefused, is_lock_timeout
from src.core.notifications.enums import WebhookEvent
from src.core.notifications.metrics import EVENT_DURATION
from src.worker.events import EventHandler

QUEUES = (
    QueueSpec(
        "notifications.incidents-events",
        [Binding("incidents.events", "topic", key) for key in WebhookEvent],
    ),
    QueueSpec(
        "notifications.projects-events",
        [
            Binding("projects.events", "topic", key)
            for key in ("member.*", "invitation.created", "project.deleting")
        ],
    ),
    QueueSpec(
        "notifications.integrations-events",
        [Binding("integrations.events", "topic", "integration.health_changed")],
    ),
    QueueSpec("notifications.content-events", [Binding("content.events", "topic", "export.*")]),
)


@asynccontextmanager
async def consume_events(config: Config, container: AsyncContainer) -> AsyncIterator[None]:
    async def handle(message: MessageV1, _attempt: int) -> None:
        start = perf_counter()
        outcome = "error"
        try:
            async with container() as scope:
                handler = await scope.get(EventHandler)
                await handler(message)
            outcome = "committed"
        except (PostgresConnectionRefused, PoolTimeout, DBAPIError) as exc:
            if (
                isinstance(exc, DBAPIError)
                and not isinstance(exc, OperationalError)
                and not is_lock_timeout(exc)
            ):
                raise
            outcome = "transient"
            raise TransientError("Notification database unavailable") from exc
        except TransientError:
            outcome = "transient"
            raise
        finally:
            EVENT_DURATION.labels(outcome).observe(perf_counter() - start)

    async with (
        await aio_pika.connect_robust(config.rabbitmq.url) as connection,
        connection.channel(publisher_confirms=True, on_return_raises=True) as channel,
    ):
        for spec in QUEUES:
            await Consumer(channel, spec, handle).start()
        yield
