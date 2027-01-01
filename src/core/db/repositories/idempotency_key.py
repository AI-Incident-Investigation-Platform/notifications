from typing import TypedDict
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import idempotency_keys


class StormMarker(TypedDict):
    window_start: str
    count: int


class IdempotencyKeyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def delete_project_markers(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(idempotency_keys).where(idempotency_keys.c.key == f"incident-storm:{project_id}")
        )

    async def storm_markers(self, user_ids: set[UUID], key: str) -> dict[UUID, StormMarker]:
        rows = await self._session.execute(
            select(idempotency_keys.c.user_id, idempotency_keys.c.response).where(
                idempotency_keys.c.user_id.in_(user_ids), idempotency_keys.c.key == key
            )
        )
        return dict(rows.tuples().all())

    async def put_storm_markers(self, key: str, markers: dict[UUID, StormMarker]) -> None:
        statement = insert(idempotency_keys)
        await self._session.execute(
            statement.on_conflict_do_update(
                index_elements=[idempotency_keys.c.user_id, idempotency_keys.c.key],
                set_={"response": statement.excluded.response},
            ).returning(idempotency_keys.c.user_id),
            [{"user_id": uid, "key": key, "response": marker} for uid, marker in markers.items()],
        )
