from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.api.serialization import IsoDateTime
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


class WebhookResponse(BaseModel):
    id: UUID
    project_id: UUID
    url: str
    events: list[str]
    active: bool
    created_at: IsoDateTime


class WebhooksResponse(BaseModel):
    items: list[WebhookResponse]


class CreatedWebhookResponse(BaseModel):
    webhook: WebhookResponse
    secret: str


class QueuedWebhookResponse(BaseModel):
    queued: bool


class WebhookDeliveryResponse(BaseModel):
    id: UUID
    webhook_id: UUID
    event_id: UUID
    status: str
    attempts: int
    last_status_code: int | None
    next_attempt_at: IsoDateTime | None
    created_at: IsoDateTime


class WebhookDeliveriesResponse(BaseModel):
    items: list[WebhookDeliveryResponse]
