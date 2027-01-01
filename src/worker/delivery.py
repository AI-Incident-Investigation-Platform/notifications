import asyncio
from datetime import UTC, datetime, timedelta

from aiip_kit.outbox.schedule import run_scheduled
from dishka import AsyncContainer

from src.core.db.dto.delivery import ClaimedDelivery
from src.core.db.uow import UnitOfWork
from src.core.notifications.delivery_sender import DeliveryLeaseLostError, DeliverySender
from src.core.rules import delivery_backoff


class DeliveryWorker:
    def __init__(self, uow: UnitOfWork, sender: DeliverySender) -> None:
        self.uow = uow
        self._sender = sender

    async def run_once(self) -> int:
        claimed = await self.uow.deliveries.claim()
        await self.uow.commit()
        for delivery in claimed:
            try:
                status_code = await self._sender.send(delivery)
            except DeliveryLeaseLostError:
                continue
            await self._finish(delivery, status_code)
        return len(claimed)

    async def _finish(self, delivery: ClaimedDelivery, status_code: int | None) -> None:
        attempts = delivery.attempts + 1
        if status_code is not None and 200 <= status_code < 300:
            status = "delivered"
        elif status_code == 410 or attempts >= 10:
            status = "dead"
        else:
            status = "failed"
        retry_after = delivery_backoff(attempts) if status == "failed" else None
        await self.uow.deliveries.finish(delivery, status, status_code, retry_after)
        await self.uow.commit()


async def run_delivery(container: AsyncContainer, stop: asyncio.Event, wake: asyncio.Event) -> None:
    async def process() -> float | None:
        async with container() as scope:
            worker = await scope.get(DeliveryWorker)
            await worker.run_once()
            return await worker.uow.deliveries.next_delay()

    async def cleanup() -> None:
        async with container() as scope:
            uow = await scope.get(UnitOfWork)
            await uow.deliveries.delete_expired(datetime.now(UTC) - timedelta(days=14))
            await uow.commit()

    await run_scheduled(stop, wake, process, cleanup, cleanup_interval=60)
