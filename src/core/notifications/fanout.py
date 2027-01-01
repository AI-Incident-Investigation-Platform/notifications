from datetime import UTC, datetime, timedelta
from itertools import batched
from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.config.config import Config
from src.core.db.dto.inbox_item import NewInboxItem
from src.core.db.uow import UnitOfWork
from src.core.notifications.inbox_live import InboxLive
from src.core.notifications.metrics import FANOUT_SIZE
from src.core.notifications.recipients import Recipients
from src.core.notifications.storm import IncidentStorm
from src.core.rules import event_view


class NotificationFanout:
    def __init__(
        self, uow: UnitOfWork, live: InboxLive, storm: IncidentStorm, config: Config
    ) -> None:
        self.uow = uow
        self._live = live
        self._storm = storm
        self._batch_size = config.service.fanout_batch_size

    @staticmethod
    def recipients(message: MessageV1) -> list[UUID]:
        if message.type in {"export.completed", "export.failed"}:
            requester = message.data.get("requested_by")
            return [UUID(str(requester))] if requester else []
        raw = message.data.get("participants") or message.data.get("user_ids")
        if not isinstance(raw, list):
            raw = [message.data.get("user_id")] if message.data.get("user_id") else []
        return list({UUID(str(value)) for value in raw if value})

    async def notify(self, kind: str, message: MessageV1, snapshot: Recipients | None) -> None:
        if message.type == "integration.health_changed" and message.data.get("status") not in {
            "degraded",
            "disconnected",
            "down",
        }:
            return
        user_ids = self.recipients(message)
        if snapshot is not None:
            if user_ids or message.type in {"export.completed", "export.failed"}:
                user_ids = [uid for uid in user_ids if uid in snapshot.user_ids]
            else:
                user_ids = list(snapshot.user_ids)
        FANOUT_SIZE.observe(len(user_ids))
        for batch in batched(user_ids, self._batch_size, strict=False):
            await self._notify_batch(batch, kind, message)

    async def _notify_batch(self, users: tuple[UUID, ...], kind: str, message: MessageV1) -> None:
        project_id = message.project_id
        # An invitation precedes membership; dormant project settings must stay inactive.
        scope = None if message.type == "invitation.created" else project_id
        flags = await self.uow.preferences.channel_flags(users, scope, kind)
        inbox = {uid for uid in users if flags[uid].get("inbox", True)}
        email_users = {uid for uid in users if flags[uid].get("email", False)}
        if not inbox and not email_users:
            return
        title, body, target = event_view(kind, message.data, project_id=project_id)
        updated: set[UUID] = set()
        if kind == "incident.created" and project_id:
            repeated = await self._storm.record(project_id, inbox | email_users)
            email_users -= repeated
            if repeated & inbox:
                updated = await self._storm.update_cards(project_id, repeated & inbox)
        if inbox:
            notification = NewInboxItem(project_id, message.message_id, kind, title, body, target)
            created = await self.uow.inbox_items.add(notification, inbox - updated)
            await self._live.publish_batch(updated | created, message)
        emails = []
        for user_id in email_users:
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
            emails.append((email, Destination.email("send.bulk")))
        await self.uow.publish_many(emails)

    async def enqueue_webhooks(self, project_id: UUID, message: MessageV1) -> None:
        hooks = await self.uow.webhooks.subscribers(project_id, message.type)
        if hooks:
            payload = message.model_dump(mode="json")
            for batch in batched(hooks, self._batch_size, strict=False):
                await self.uow.deliveries.add_webhooks(batch, message.message_id, payload)
