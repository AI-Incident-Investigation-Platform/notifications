from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class PreferenceChannel:
    project_id: UUID | None
    kind: str
    channel: str
    enabled: bool
