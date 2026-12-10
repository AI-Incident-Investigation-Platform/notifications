from uuid import UUID

from src.api.errors import NotificationNotFoundError
from src.api.inbox.dto import InboxPage, InboxRead
from src.core.db.uow import UnitOfWork
from src.core.notifications.inbox_live import InboxLive


class InboxService:
    def __init__(self, uow: UnitOfWork, live: InboxLive) -> None:
        self.uow = uow
        self._live = live

    async def list_inbox(
        self,
        user_id: UUID,
        unread: bool | None,
        project_id: UUID | None,
        cursor: UUID | None,
        limit: int,
    ) -> InboxPage:
        rows = await self.uow.inbox_items.page(user_id, unread, project_id, cursor, limit + 1)
        return InboxPage(
            items=tuple(rows[:limit]),
            next_cursor=str(rows[limit - 1].id) if len(rows) > limit else None,
        )

    async def unread_count(self, user_id: UUID) -> int:
        return await self.uow.inbox_items.unread_count(user_id)

    async def read(self, user_id: UUID, request: InboxRead) -> int:
        updated = await self.uow.inbox_items.mark_read(user_id, request.ids, request.before)
        await self._live.publish_changed(user_id)
        await self.uow.commit()
        return updated

    async def delete_item(self, user_id: UUID, item_id: UUID) -> None:
        if not await self.uow.inbox_items.delete_item(user_id, item_id):
            raise NotificationNotFoundError
        await self._live.publish_changed(user_id)
        await self.uow.commit()
