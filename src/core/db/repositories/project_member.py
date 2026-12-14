from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import membership_versions, project_members


class ProjectMemberRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            insert(project_members)
            .values(project_id=project_id, user_id=user_id)
            .on_conflict_do_nothing()
        )

    async def advance(self, project_id: UUID, user_id: UUID, version: int | None) -> bool:
        table = membership_versions
        if version is None:
            # Legacy events cannot overwrite a versioned membership.
            current = await self._session.scalar(
                select(table.c.acl_version).where(
                    table.c.project_id == project_id, table.c.user_id == user_id
                )
            )
            return current is None
        updated = await self._session.scalar(
            insert(table)
            .values(project_id=project_id, user_id=user_id, acl_version=version)
            .on_conflict_do_update(
                index_elements=[table.c.project_id, table.c.user_id],
                set_={"acl_version": version},
                where=table.c.acl_version < version,
            )
            .returning(table.c.acl_version)
        )
        return updated is not None

    async def latest_version(self, project_id: UUID) -> int:
        table = membership_versions
        version = await self._session.scalar(
            select(func.max(table.c.acl_version)).where(table.c.project_id == project_id)
        )
        return version or 0

    async def delete(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            delete(project_members).where(
                project_members.c.project_id == project_id, project_members.c.user_id == user_id
            )
        )

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(membership_versions).where(membership_versions.c.project_id == project_id)
        )
        await self._session.execute(
            delete(project_members).where(project_members.c.project_id == project_id)
        )
