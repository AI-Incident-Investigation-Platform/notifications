from aiip_kit.errors import ProjectNotFoundError

from src.api.preferences.dto import Preference
from src.api.preferences.presenter import PreferencesPresenter
from src.core.db.dto.preference import PreferenceChannel
from src.core.db.uow import UnitOfWork
from src.core.notifications.enums import Channel
from src.core.notifications.memberships import MembershipSource
from src.core.security.service import AuthenticatedUser


class PreferencesService:
    def __init__(self, uow: UnitOfWork, memberships: MembershipSource) -> None:
        self.uow = uow
        self._memberships = memberships

    async def get_preferences(self, principal: AuthenticatedUser) -> tuple[Preference, ...]:
        visible = await self._memberships.projects(principal.access_token)
        rows = await self.uow.preferences.list(principal.user_id, visible)
        return PreferencesPresenter.group(rows)

    async def patch_preferences(
        self, principal: AuthenticatedUser, entries: tuple[Preference, ...]
    ) -> None:
        if not entries:
            return
        project_ids = tuple(
            dict.fromkeys(entry.project_id for entry in entries if entry.project_id)
        )
        if project_ids:
            visible = await self._memberships.projects(principal.access_token)
            for project_id in project_ids:
                if project_id not in visible:
                    raise ProjectNotFoundError(project_id)
            deleted = await self.uow.tombstones.lock_and_find_deleted(project_ids)
            if deleted is not None:
                raise ProjectNotFoundError(deleted)
        keys = [(entry.project_id, entry.kind) for entry in entries]
        rows = [
            PreferenceChannel(entry.project_id, entry.kind, channel, channel in entry.channels)
            for entry in entries
            if entry.channels is not None
            for channel in Channel
        ]
        await self.uow.preferences.replace_pairs(principal.user_id, keys, rows)
        await self.uow.commit()
