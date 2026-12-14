from datetime import UTC, datetime, timedelta
from uuid import UUID

from src.core.db.uow import UnitOfWork


class IncidentStorm:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def record(self, project_id: UUID, users: set[UUID]) -> set[UUID]:
        # EventHandler holds the project lock until marker, inbox and outbox commit.
        now = datetime.now(UTC)
        since = now - timedelta(minutes=5)
        marker_key = f"incident-storm:{project_id}"
        markers = await self.uow.idempotency_keys.storm_markers(users, marker_key)
        repeated = set()
        for uid in users:
            marker = markers.get(uid)
            if marker and datetime.fromisoformat(marker["window_start"]) >= since:
                marker["count"] += 1
                repeated.add(uid)
            else:
                markers[uid] = {"window_start": now.isoformat(), "count": 1}
        await self.uow.idempotency_keys.put_storm_markers(marker_key, markers)
        return repeated

    async def update_cards(self, project_id: UUID, users: set[UUID]) -> set[UUID]:
        return await self.uow.inbox_items.add_to_storm(
            project_id, users, datetime.now(UTC) - timedelta(minutes=5)
        )
