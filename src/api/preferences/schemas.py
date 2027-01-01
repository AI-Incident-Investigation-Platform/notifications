from typing import Literal, Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.api.preferences.dto import Preference
from src.core.notifications.enums import NotificationKind


class PreferenceItem(BaseModel):
    project_id: UUID | None = None
    kind: str
    channels: list[Literal["inbox", "email"]] | None

    @model_validator(mode="after")
    def check(self) -> Self:
        if self.kind not in NotificationKind:
            raise ValueError("Invalid preference")
        if self.channels is not None and len(self.channels) != len(set(self.channels)):
            raise ValueError("Invalid preference")
        return self

    def to_dto(self) -> Preference:
        channels = None if self.channels is None else tuple(self.channels)
        return Preference(self.project_id, self.kind, channels)


class PreferencesRequest(BaseModel):
    items: list[PreferenceItem] = Field(max_length=500)

    @model_validator(mode="after")
    def unique_preferences(self) -> Self:
        keys = {(item.project_id, item.kind) for item in self.items}
        if len(keys) != len(self.items):
            raise ValueError("Duplicate preference")
        return self


class PreferenceResponse(BaseModel):
    project_id: UUID | None
    kind: str
    channels: list[str]


class PreferencesResponse(BaseModel):
    items: list[PreferenceResponse]
