from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.uow import UnitOfWork


class InboxLive:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def publish_changed(self, user_id: UUID, source: MessageV1 | None = None) -> None:
        count = await self.uow.inbox_items.unread_count(user_id)
        payload = {"type": "inbox.changed", "unread_count": count}
        message = (
            source.caused("inbox.changed", "notifications", payload)
            if source is not None
            else MessageV1.event("inbox.changed", "notifications", payload)
        )
        await self.uow.publish(message, Destination.live("notifications", f"user.{user_id}"))
