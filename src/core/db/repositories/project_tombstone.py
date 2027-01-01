from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import project_tombstones


class ProjectTombstoneRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def lock_and_find_deleted(self, project_ids: tuple[UUID, ...]) -> UUID | None:
        # Тот же ключ, что в lock_project. После ожидания нужен свежий снимок READ COMMITTED.
        await self._session.execute(
            text(
                "SELECT pg_advisory_xact_lock_shared(hashtextextended(id, 0)) "
                "FROM unnest(CAST(:ids AS text[])) AS projects(id) ORDER BY id"
            ),
            {"ids": [str(project_id) for project_id in project_ids]},
        )
        return await self._session.scalar(
            select(project_tombstones.c.project_id)
            .where(project_tombstones.c.project_id.in_(project_ids))
            .limit(1)
        )

    async def version(self, project_id: UUID) -> int | None:
        return await self._session.scalar(
            select(project_tombstones.c.lifecycle_version).where(
                project_tombstones.c.project_id == project_id
            )
        )

    async def add(self, project_id: UUID, lifecycle_version: int) -> None:
        await self._session.execute(
            insert(project_tombstones)
            .values(project_id=project_id, lifecycle_version=lifecycle_version)
            .on_conflict_do_nothing()
        )
