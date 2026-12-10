from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class WebhookInfo:
    id: UUID
    project_id: UUID
    url: str
    events: list[str]
    active: bool
    created_at: datetime
