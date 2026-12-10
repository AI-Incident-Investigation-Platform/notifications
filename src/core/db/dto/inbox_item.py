from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class NewInboxItem:
    user_id: UUID
    project_id: UUID | None
    event_id: UUID
    kind: str
    title: str
    body: str
    target: dict[str, str]


@dataclass(frozen=True)
class InboxItem:
    id: UUID
    user_id: UUID
    project_id: UUID | None
    source_event_id: UUID
    kind: str
    title: str
    body: str
    target: dict[str, str]
    read_at: datetime | None
    coalesce_key: str | None
    coalesce_count: int
    created_at: datetime
