from uuid import UUID, uuid7

from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.channel import ChannelInfo
from src.core.db.models import channels


class ChannelRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def for_user(self, user_id: UUID) -> list[ChannelInfo]:
        result = await self._session.execute(
            select(channels.c.id, channels.c.type, channels.c.title, channels.c.created_at).where(
                channels.c.user_id == user_id
            )
        )
        return [ChannelInfo(**row) for row in result.mappings()]

    async def ids(self, user_id: UUID) -> list[UUID]:
        result = await self._session.scalars(
            select(channels.c.id).where(channels.c.user_id == user_id)
        )
        return list(result)

    async def chat_id(self, channel_id: UUID | None) -> str | None:
        return await self._session.scalar(
            select(channels.c.chat_id).where(channels.c.id == channel_id)
        )

    async def add_telegram(self, user_id: UUID, chat_id: str, title: str) -> None:
        await self._session.execute(
            insert(channels).values(
                id=uuid7(), user_id=user_id, type="telegram", title=title[:256], chat_id=chat_id
            )
        )

    async def delete(self, user_id: UUID, channel_id: UUID) -> bool:
        result = await self._session.execute(
            delete(channels)
            .where(channels.c.id == channel_id, channels.c.user_id == user_id)
            .returning(channels.c.id)
        )
        return result.scalar_one_or_none() is not None
