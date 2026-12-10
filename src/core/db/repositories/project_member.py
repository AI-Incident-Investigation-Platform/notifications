from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import project_members


class ProjectMemberRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            insert(project_members)
            .values(project_id=project_id, user_id=user_id)
            .on_conflict_do_nothing()
        )

    async def list(self, project_id: UUID) -> list[UUID]:
        result = await self._session.scalars(
            select(project_members.c.user_id).where(project_members.c.project_id == project_id)
        )
        return list(result)

    async def contains(self, project_id: UUID, user_id: UUID) -> bool:
        return (
            await self._session.scalar(
                select(project_members.c.user_id).where(
                    project_members.c.project_id == project_id, project_members.c.user_id == user_id
                )
            )
        ) is not None

    async def delete(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            delete(project_members).where(
                project_members.c.project_id == project_id, project_members.c.user_id == user_id
            )
        )

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(project_members).where(project_members.c.project_id == project_id)
        )
