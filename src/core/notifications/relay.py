import asyncio

from aiip_kit.messaging.publisher import AmqpPublisher
from aiip_kit.outbox.relay import OutboxRelay, RelaySettings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.config.config import Config
from src.core.db.models import outbox


class NotificationRelay(OutboxRelay):
    """Poll once when idle; drain a backlog using independent leased batches."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        publisher: AmqpPublisher,
        config: Config,
    ) -> None:
        settings = RelaySettings()
        super().__init__(sessions, outbox, publisher, settings)
        self._batch_size = settings.batch_size
        self._parallelism = min(config.service.relay_parallelism, config.database.pool_size)
        self._backlog = False

    async def run_once(self) -> int:
        if not self._backlog or self._parallelism == 1:
            sent = await super().run_once()
            self._backlog = sent == self._batch_size
            return sent

        # Each run_once claims its own lease via SKIP LOCKED. The kit still owns
        # publisher confirms, retries, lease checks, polling and periodic cleanup.
        self._backlog = False
        async with asyncio.TaskGroup() as group:
            batches = []
            for _ in range(self._parallelism):
                batches.append(group.create_task(super().run_once()))
        sent = sum(batch.result() for batch in batches)
        self._backlog = sent == self._parallelism * self._batch_size
        return sent
