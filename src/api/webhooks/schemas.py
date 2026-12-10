from typing import Self

from pydantic import BaseModel, Field, model_validator

from src.api.webhooks.dto import WebhookChanges, WebhookSettings
from src.core.notifications.enums import WebhookEvent


class WebhookCreate(BaseModel):
    url: str = Field(max_length=2048)
    events: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def check(self) -> Self:
        if not set(self.events) <= set(WebhookEvent) or len(self.events) != len(set(self.events)):
            raise ValueError("Invalid webhook events")
        return self

    def to_dto(self) -> WebhookSettings:
        return WebhookSettings(self.url, tuple(self.events))


class WebhookPatch(BaseModel):
    url: str | None = Field(default=None, max_length=2048)
    events: list[str] | None = None
    active: bool | None = None

    @model_validator(mode="after")
    def check(self) -> Self:
        if self.events is not None and (
            not self.events or not set(self.events) <= set(WebhookEvent)
        ):
            raise ValueError("Invalid webhook events")
        return self

    def to_dto(self) -> WebhookChanges:
        return WebhookChanges(
            self.url, tuple(self.events) if self.events is not None else None, self.active
        )
