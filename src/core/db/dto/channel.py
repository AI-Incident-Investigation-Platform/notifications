from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class ChannelInfo:
    id: UUID
    type: str
    title: str
    created_at: datetime
