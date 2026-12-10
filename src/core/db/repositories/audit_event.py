from uuid import UUID, uuid7

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import audit_events


class AuditEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, actor_id: UUID, action: str, target_id: UUID) -> None:
        await self._session.execute(
            insert(audit_events).values(
                id=uuid7(), actor_id=actor_id, action=action, target_id=target_id
            )
        )
