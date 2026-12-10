from typing import TypedDict
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import idempotency_keys


class StormMarker(TypedDict):
    window_start: str
    count: int


class IdempotencyKeyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def storm_marker(self, user_id: UUID, key: str) -> StormMarker | None:
        return await self._session.scalar(
            select(idempotency_keys.c.response).where(
                idempotency_keys.c.user_id == user_id, idempotency_keys.c.key == key
            )
        )

    async def put_storm_marker(self, user_id: UUID, key: str, marker: StormMarker) -> None:
        await self._session.execute(
            insert(idempotency_keys)
            .values(user_id=user_id, key=key, response=marker)
            .on_conflict_do_update(
                index_elements=[idempotency_keys.c.user_id, idempotency_keys.c.key],
                set_={"response": marker},
            )
        )
