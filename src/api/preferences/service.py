from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.api.preferences.dto import Preference
from src.api.preferences.presenter import PreferencesPresenter
from src.core.db.uow import UnitOfWork
from src.core.notifications.enums import Channel


class PreferencesService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def get_preferences(self, user_id: UUID) -> tuple[Preference, ...]:
        rows = await self.uow.preferences.list(user_id)
        return PreferencesPresenter.group(rows)

    async def put_preferences(self, principal: Principal, entries: tuple[Preference, ...]) -> None:
        project_ids = dict.fromkeys(entry.project_id for entry in entries if entry.project_id)
        for project_id in project_ids:
            await self._access.grant(principal, project_id)
        await self.uow.preferences.delete_user(principal.user_id)
        for entry in entries:
            for channel in Channel:
                await self.uow.preferences.add(
                    principal.user_id,
                    entry.project_id,
                    entry.kind,
                    channel,
                    channel in entry.channels,
                )
        await self.uow.commit()
