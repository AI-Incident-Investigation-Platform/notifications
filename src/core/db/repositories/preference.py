from uuid import UUID

from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.preference import PreferenceChannel
from src.core.db.models import preferences


class PreferenceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list(self, user_id: UUID) -> list[PreferenceChannel]:
        result = await self._session.execute(
            select(preferences).where(preferences.c.user_id == user_id)
        )
        return [
            PreferenceChannel(row.project_id, row.event_kind, row.channel, row.enabled)
            for row in result
        ]

    async def add(
        self, user_id: UUID, project_id: UUID | None, kind: str, channel: str, enabled: bool
    ) -> None:
        await self._session.execute(
            insert(preferences).values(
                user_id=user_id,
                project_id=project_id,
                project_key=project_id or UUID(int=0),
                event_kind=kind,
                channel=channel,
                enabled=enabled,
            )
        )

    async def channel_flags(
        self, user_ids: tuple[UUID, ...], project_id: UUID | None, kind: str
    ) -> dict[UUID, dict[str, bool]]:
        default_project = UUID(int=0)
        rows = await self._session.execute(
            select(preferences.c.user_id, preferences.c.channel, preferences.c.enabled)
            .where(
                preferences.c.user_id.in_(user_ids),
                preferences.c.event_kind == kind,
                preferences.c.project_key.in_([default_project, project_id or default_project]),
            )
            .order_by(preferences.c.project_key)
        )
        # The zero UUID sorts first, so project overrides replace global defaults.
        flags: dict[UUID, dict[str, bool]] = {uid: {} for uid in user_ids}
        for uid, channel, enabled in rows:
            flags[uid][channel] = enabled
        return flags

    async def delete_user(self, user_id: UUID) -> None:
        await self._session.execute(delete(preferences).where(preferences.c.user_id == user_id))

    async def delete_member(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            delete(preferences).where(
                preferences.c.user_id == user_id, preferences.c.project_id == project_id
            )
        )

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(preferences).where(preferences.c.project_id == project_id)
        )
