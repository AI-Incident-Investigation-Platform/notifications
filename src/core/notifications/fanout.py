from datetime import UTC, datetime, timedelta
from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.dto.inbox_item import NewInboxItem
from src.core.db.uow import UnitOfWork
from src.core.notifications.inbox_live import InboxLive
from src.core.notifications.storm import IncidentStorm
from src.core.rules import event_view


class NotificationFanout:
    def __init__(self, uow: UnitOfWork, live: InboxLive, storm: IncidentStorm) -> None:
        self.uow = uow
        self._live = live
        self._storm = storm

    @staticmethod
    def recipients(message: MessageV1) -> list[UUID]:
        if message.type == "export.completed":
            requester = message.data.get("requested_by")
            return [UUID(str(requester))] if requester else []
        raw = message.data.get("participants") or message.data.get("user_ids")
        if not isinstance(raw, list):
            raw = [message.data.get("user_id")] if message.data.get("user_id") else []
        return list({UUID(str(value)) for value in raw if value})

    async def notify(self, kind: str, message: MessageV1) -> None:
        if message.type == "integration.health_changed" and message.data.get("status") not in {
            "degraded",
            "disconnected",
            "down",
        }:
            return
        user_ids = self.recipients(message)
        if message.project_id and not user_ids and message.type != "export.completed":
            user_ids = await self.uow.members.list(message.project_id)
        for user_id in user_ids:
            if message.project_id:
                is_member = await self.uow.members.contains(message.project_id, user_id)
                if not is_member and message.type not in {"member.added", "invitation.created"}:
                    continue
            await self._notify_user(user_id, kind, message)

    async def _notify_user(self, user_id: UUID, kind: str, message: MessageV1) -> None:
        project_id = message.project_id
        flags = await self.uow.preferences.channel_flags(user_id, project_id, kind)
        inbox_enabled = flags.get("inbox", True)
        email_enabled = flags.get("email", False)
        telegram_enabled = flags.get("telegram", False)
        if not (inbox_enabled or email_enabled or telegram_enabled):
            return
        title, body, target = event_view(kind, message.data, project_id=project_id)
        key, coalesced = None, False
        if kind == "incident.created" and project_id:
            key, coalesced = await self._storm.record(user_id, project_id, inbox_enabled)
        if inbox_enabled:
            notification = NewInboxItem(
                user_id, project_id, message.message_id, kind, title, body, target
            )
            if coalesced or await self.uow.inbox_items.add(notification, key):
                await self._live.publish_changed(user_id, message)
        if coalesced:
            return
        if email_enabled:
            email = message.caused(
                "send.bulk",
                "notifications",
                {
                    "user_id": str(user_id),
                    "kind": kind,
                    "title": title,
                    "body": body,
                    "target": target,
                },
                kind="command",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            await self.uow.publish(email, Destination.email("send.bulk"))
        if telegram_enabled:
            payload: dict[str, object] = {
                "title": title,
                "body": body,
                "project_id": str(project_id) if project_id else None,
            }
            for channel_id in await self.uow.channels.ids(user_id):
                await self.uow.deliveries.add_telegram(channel_id, message.message_id, payload)

    async def enqueue_webhooks(self, project_id: UUID, message: MessageV1) -> None:
        for hook_id in await self.uow.webhooks.subscribers(project_id, message.type):
            await self.uow.deliveries.add_webhook(
                hook_id, message.message_id, message.model_dump(mode="json")
            )
