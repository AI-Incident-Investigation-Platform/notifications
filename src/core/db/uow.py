from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.inbox import InboxGuard
from aiip_kit.outbox.writer import OutboxWriter
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import inbox, outbox
from src.core.db.repositories.audit_event import AuditEventRepository
from src.core.db.repositories.channel import ChannelRepository
from src.core.db.repositories.delivery import DeliveryRepository
from src.core.db.repositories.idempotency_key import IdempotencyKeyRepository
from src.core.db.repositories.inbox_item import InboxItemRepository
from src.core.db.repositories.preference import PreferenceRepository
from src.core.db.repositories.project_member import ProjectMemberRepository
from src.core.db.repositories.project_tombstone import ProjectTombstoneRepository
from src.core.db.repositories.telegram_link import TelegramLinkRepository
from src.core.db.repositories.webhook import WebhookRepository


class UnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._guard = InboxGuard(inbox)
        self._writer = OutboxWriter(outbox)
        self.inbox_items = InboxItemRepository(session)
        self.preferences = PreferenceRepository(session)
        self.channels = ChannelRepository(session)
        self.telegram_links = TelegramLinkRepository(session)
        self.deliveries = DeliveryRepository(session)
        self.webhooks = WebhookRepository(session)
        self.audit = AuditEventRepository(session)
        self.members = ProjectMemberRepository(session)
        self.tombstones = ProjectTombstoneRepository(session)
        self.idempotency_keys = IdempotencyKeyRepository(session)

    async def accept(self, message: MessageV1) -> bool:
        return await self._guard.accept(self._session, "notifications", message)

    async def publish(self, message: MessageV1, destination: Destination) -> None:
        await self._writer.add(self._session, message, destination)

    async def lock_project(self, project_id: UUID) -> None:
        await self._session.execute(
            select(func.pg_advisory_xact_lock(func.hashtextextended(str(project_id), 0)))
        )

    async def lock(self, key: int) -> None:
        await self._session.execute(select(func.pg_advisory_xact_lock(key)))

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()
