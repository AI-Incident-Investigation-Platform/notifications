from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class ClaimedDelivery:
    id: UUID
    token: UUID
    webhook_id: UUID | None
    channel_id: UUID | None
    payload: dict[str, object]
    attempts: int


@dataclass(frozen=True)
class WebhookDelivery:
    id: UUID
    webhook_id: UUID
    event_id: UUID
    status: str
    attempts: int
    last_status_code: int | None
    next_attempt_at: datetime | None
    created_at: datetime
