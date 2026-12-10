from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import insert, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import telegram_links


class TelegramLinkRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, user_id: UUID, digest: str, expiry: datetime) -> None:
        await self._session.execute(
            insert(telegram_links).values(code_hash=digest, user_id=user_id, expires_at=expiry)
        )

    async def redeem(self, digest: str) -> UUID | None:
        result = await self._session.execute(
            update(telegram_links)
            .where(
                telegram_links.c.code_hash == digest,
                telegram_links.c.used_at.is_(None),
                telegram_links.c.expires_at > datetime.now(UTC),
            )
            .values(used_at=datetime.now(UTC))
            .returning(telegram_links.c.user_id)
        )
        return result.scalar_one_or_none()
