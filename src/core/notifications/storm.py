import hashlib
from datetime import UTC, datetime, timedelta
from uuid import UUID

from src.core.db.uow import UnitOfWork


class IncidentStorm:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def record(
        self, user_id: UUID, project_id: UUID, inbox_enabled: bool
    ) -> tuple[str, bool]:
        key = f"{user_id}:{project_id}:incident.created"
        lock_key = int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") & (
            (1 << 63) - 1
        )
        await self.uow.lock(lock_key)
        now = datetime.now(UTC)
        since = now - timedelta(minutes=5)
        marker_key = f"incident-storm:{project_id}"
        marker = await self.uow.idempotency_keys.storm_marker(user_id, marker_key)
        coalesced = marker is not None and datetime.fromisoformat(marker["window_start"]) >= since
        if marker is not None and coalesced:
            marker["count"] += 1
        else:
            marker = {"window_start": now.isoformat(), "count": 1}
        await self.uow.idempotency_keys.put_storm_marker(user_id, marker_key, marker)
        if coalesced and inbox_enabled:
            await self.uow.inbox_items.add_to_storm(user_id, key, since)
        return key, coalesced
