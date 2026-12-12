from typing import Literal, Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.api.preferences.dto import Preference
from src.core.notifications.enums import NotificationKind


class PreferenceItem(BaseModel):
    project_id: UUID | None = None
    kind: str
    channels: list[Literal["inbox", "email", "telegram"]]

    @model_validator(mode="after")
    def check(self) -> Self:
        if self.kind not in NotificationKind or len(self.channels) != len(set(self.channels)):
            raise ValueError("Invalid preference")
        return self

    def to_dto(self) -> Preference:
        return Preference(self.project_id, self.kind, tuple(self.channels))


class PreferencesRequest(BaseModel):
    items: list[PreferenceItem] = Field(max_length=500)


class PreferenceResponse(BaseModel):
    project_id: UUID | None
    kind: str
    channels: list[str]


class PreferencesResponse(BaseModel):
    items: list[PreferenceResponse]
