from uuid import UUID

from aiip_kit.errors import TransientError
from aiip_kit.messaging.message import MessageV1

from src.core.db.uow import UnitOfWork
from src.core.notifications.cleanup import ProjectCleanup
from src.core.notifications.enums import NotificationKind, WebhookEvent
from src.core.notifications.fanout import NotificationFanout
from src.core.notifications.metrics import RECIPIENT_LOOKUP
from src.core.notifications.recipients import RecipientSource

EVENT_KINDS = {
    "integration.health_changed": "integration.degraded",
    "export.completed": "export.ready",
    "invitation.created": "invitation.received",
}


class EventHandler:
    def __init__(
        self,
        uow: UnitOfWork,
        fanout: NotificationFanout,
        cleanup: ProjectCleanup,
        recipients: RecipientSource,
    ) -> None:
        self.uow = uow
        self._fanout = fanout
        self._cleanup = cleanup
        self._recipients = recipients

    async def __call__(self, message: MessageV1) -> None:
        if message.type == "project.deleting":
            participants = message.data.get("participants")
            if isinstance(participants, list) and "notifications" not in participants:
                return
        await self._handle(message)
        await self.uow.commit()

    async def _handle(self, message: MessageV1) -> None:
        project_id = message.project_id
        kind = EVENT_KINDS.get(message.type, message.type)
        snapshot = None
        if project_id and kind in NotificationKind and message.type != "invitation.created":
            with RECIPIENT_LOOKUP.time():
                snapshot = await self._recipients.fetch(project_id)
        if project_id is not None:
            await self.uow.lock_project(project_id)
            tombstone = await self.uow.tombstones.version(project_id)
            if tombstone is not None and (
                message.type != "project.deleting" or message.lifecycle_version != tombstone
            ):
                return
        if not await self.uow.accept(message):
            return
        if project_id and message.type in {"member.added", "member.removed"}:
            user_id = UUID(message.data["user_id"])
            if not await self.uow.members.advance(project_id, user_id, message.aggregate_version):
                return
        if project_id and snapshot is not None:
            if not snapshot.acl_version:
                return
            if snapshot.acl_version < await self.uow.members.latest_version(project_id):
                raise TransientError("Membership changed during recipient lookup")
        if message.type == "member.removed":
            await self._cleanup.remove_member(message)
            return
        if message.type == "project.deleting":
            await self._cleanup.delete_project(message)
            return
        if message.type == "member.added" and project_id:
            if snapshot is None or UUID(message.data["user_id"]) not in snapshot.user_ids:
                return
            await self.uow.members.add(project_id, UUID(message.data["user_id"]))
        if kind in NotificationKind:
            await self._fanout.notify(kind, message, snapshot)
        if project_id and message.type in WebhookEvent:
            await self._fanout.enqueue_webhooks(project_id, message)
