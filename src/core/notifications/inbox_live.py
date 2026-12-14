from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.uow import UnitOfWork


class InboxLive:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def publish_changed(self, user_id: UUID, source: MessageV1 | None = None) -> None:
        await self.publish_batch({user_id}, source)

    async def publish_batch(self, users: set[UUID], source: MessageV1 | None) -> None:
        if not users:
            return
        counts = await self.uow.inbox_items.unread_counts(users)
        messages = []
        for uid in users:
            payload = {"type": "inbox.changed", "unread_count": counts.get(uid, 0)}
            message = (
                source.caused("inbox.changed", "notifications", payload)
                if source is not None
                else MessageV1.event("inbox.changed", "notifications", payload)
            )
            messages.append((message, Destination.live("notifications", f"user.{uid}")))
        await self.uow.publish_many(messages)
