from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.inbox_item import InboxItem


@dataclass(frozen=True)
class InboxRead:
    ids: tuple[UUID, ...] | None
    before: datetime | None


@dataclass(frozen=True)
class InboxPage:
    items: tuple[InboxItem, ...]
    next_cursor: str | None
