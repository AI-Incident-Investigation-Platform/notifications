from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import project_tombstones


class ProjectTombstoneRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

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
