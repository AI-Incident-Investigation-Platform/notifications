from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class Preference:
    project_id: UUID | None
    kind: str
    channels: tuple[str, ...] | None
