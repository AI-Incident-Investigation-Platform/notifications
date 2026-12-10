from dataclasses import dataclass

from src.core.db.dto.webhook import WebhookInfo


@dataclass(frozen=True)
class WebhookSettings:
    url: str
    events: tuple[str, ...]


@dataclass(frozen=True)
class WebhookChanges:
    url: str | None
    events: tuple[str, ...] | None
    active: bool | None


@dataclass(frozen=True)
class CreatedWebhook:
    webhook: WebhookInfo
    secret: str
