import asyncio
from contextlib import suppress
from datetime import UTC, datetime, timedelta

from dishka import AsyncContainer

from src.core.db.dto.delivery import ClaimedDelivery
from src.core.db.uow import UnitOfWork
from src.core.notifications.delivery_sender import DeliverySender
from src.core.rules import delivery_backoff


class DeliveryWorker:
    def __init__(self, uow: UnitOfWork, sender: DeliverySender) -> None:
        self.uow = uow
        self._sender = sender

    async def run_once(self) -> int:
        claimed = await self.uow.deliveries.claim(datetime.now(UTC))
        await self.uow.commit()
        for delivery in claimed:
            status_code = await self._sender.send(delivery)
            await self._finish(delivery, status_code)
        await self.uow.deliveries.delete_expired(datetime.now(UTC) - timedelta(days=14))
        await self.uow.commit()
        return len(claimed)

    async def _finish(self, delivery: ClaimedDelivery, status_code: int | None) -> None:
        attempts = delivery.attempts + 1
        if status_code is not None and 200 <= status_code < 300:
            status = "delivered"
        elif status_code == 410 or attempts >= 10:
            status = "dead"
        else:
            status = "failed"
        next_attempt = (
            datetime.now(UTC) + delivery_backoff(attempts) if status == "failed" else None
        )
        await self.uow.deliveries.finish(delivery, status, status_code, next_attempt)
        await self.uow.commit()


async def run_delivery(
    container: AsyncContainer, stop: asyncio.Event, poll_interval: float
) -> None:
    while not stop.is_set():
        async with container() as scope:
            worker = await scope.get(DeliveryWorker)
            await worker.run_once()
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), poll_interval)
