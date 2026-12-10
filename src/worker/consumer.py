from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import aio_pika
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from dishka import AsyncContainer

from src.core.config.config import Config
from src.core.notifications.enums import WebhookEvent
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
        async with container() as scope:
            handler = await scope.get(EventHandler)
            await handler(message)

    async with (
        await aio_pika.connect_robust(config.rabbitmq.url) as connection,
        connection.channel(publisher_confirms=True) as channel,
    ):
        for spec in QUEUES:
            await Consumer(channel, spec, handle).start()
        yield
