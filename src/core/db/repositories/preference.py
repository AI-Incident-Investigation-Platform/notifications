from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import ColumnElement, Uuid, any_, bindparam, delete, func, insert, select, tuple_
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.preference import PreferenceChannel
from src.core.db.models import preferences


class PreferenceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _visible(user_id: UUID, projects: set[UUID]) -> ColumnElement[bool]:
        ids = bindparam("ids", list(projects), type_=ARRAY(Uuid()))
        scope = preferences.c.project_id.is_(None) | (preferences.c.project_id == any_(ids))
        return (preferences.c.user_id == user_id) & scope

    async def list(self, user_id: UUID, projects: set[UUID]) -> list[PreferenceChannel]:
        result = await self._session.execute(
            select(preferences).where(self._visible(user_id, projects))
        )
        return [
            PreferenceChannel(row.project_id, row.event_kind, row.channel, row.enabled)
            for row in result
        ]

    async def add(
        self, user_id: UUID, project_id: UUID | None, kind: str, channel: str, enabled: bool
    ) -> None:
        await self._insert(user_id, [PreferenceChannel(project_id, kind, channel, enabled)])

    async def replace_pairs(
        self,
        user_id: UUID,
        keys: Sequence[tuple[UUID | None, str]],
        rows: Sequence[PreferenceChannel],
    ) -> None:
        # У пустого списка нет строки для FOR UPDATE. Два int отделяют ключ от блокировок проекта.
        await self._session.execute(
            select(func.pg_advisory_xact_lock(1, func.hashtext(str(user_id))))
        )
        pairs = [(project_id or UUID(int=0), kind) for project_id, kind in keys]
        await self._session.execute(
            delete(preferences).where(
                preferences.c.user_id == user_id,
                tuple_(preferences.c.project_key, preferences.c.event_kind).in_(pairs),
                preferences.c.channel.in_(("inbox", "email")),
            )
        )
        if rows:
            await self._insert(user_id, rows)

    async def _insert(self, user_id: UUID, rows: Sequence[PreferenceChannel]) -> None:
        await self._session.execute(
            insert(preferences).values(
                [
                    {
                        "user_id": user_id,
                        "project_id": row.project_id,
                        "project_key": row.project_id or UUID(int=0),
                        "event_kind": row.kind,
                        "channel": row.channel,
                        "enabled": row.enabled,
                    }
                    for row in rows
                ]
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

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(preferences).where(preferences.c.project_id == project_id)
        )
