from uuid import UUID

from aiip_kit.messaging.message import MessageV1

from src.core.db.uow import UnitOfWork
from src.core.notifications.cleanup import ProjectCleanup
from src.core.notifications.enums import NotificationKind, WebhookEvent
from src.core.notifications.fanout import NotificationFanout

EVENT_KINDS = {
    "integration.health_changed": "integration.degraded",
    "export.completed": "export.ready",
    "invitation.created": "invitation.received",
}


class EventHandler:
    def __init__(
        self, uow: UnitOfWork, fanout: NotificationFanout, cleanup: ProjectCleanup
    ) -> None:
        self.uow = uow
        self._fanout = fanout
        self._cleanup = cleanup

    async def __call__(self, message: MessageV1) -> None:
        await self._handle(message)
        await self.uow.commit()

    async def _handle(self, message: MessageV1) -> None:
        project_id = message.project_id
        if project_id is not None:
            await self.uow.lock_project(project_id)
            tombstone = await self.uow.tombstones.version(project_id)
            if tombstone is not None and (
                message.type != "project.deleting" or message.lifecycle_version != tombstone
            ):
                return
        if not await self.uow.accept(message):
            return
        if message.type == "member.removed":
            await self._cleanup.remove_member(message)
            return
        if message.type == "project.deleting":
            await self._cleanup.delete_project(message)
            return
        if message.type == "member.added" and project_id:
            await self.uow.members.add(project_id, UUID(message.data["user_id"]))
        kind = EVENT_KINDS.get(message.type, message.type)
        if kind in NotificationKind:
            await self._fanout.notify(kind, message)
        if project_id and message.type in WebhookEvent:
            await self._fanout.enqueue_webhooks(project_id, message)
