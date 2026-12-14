from collections.abc import Iterable
from uuid import UUID

from src.api.preferences.dto import Preference
from src.core.db.dto.preference import PreferenceChannel
from src.core.notifications.enums import Channel


class PreferencesPresenter:
    @staticmethod
    def group(rows: Iterable[PreferenceChannel]) -> tuple[Preference, ...]:
        groups: dict[tuple[UUID | None, str], list[str]] = {}
        for row in rows:
            if row.channel not in Channel:
                continue
            enabled = groups.setdefault((row.project_id, row.kind), [])
            if row.enabled:
                enabled.append(row.channel)
        return tuple(
            Preference(project_id, kind, tuple(channels))
            for (project_id, kind), channels in groups.items()
        )
