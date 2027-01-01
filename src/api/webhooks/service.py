import asyncio
import base64
import secrets
from dataclasses import asdict
from datetime import UTC, datetime
from uuid import UUID, uuid7

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import ProjectNotFoundError
from aiip_kit.messaging.message import MessageV1

from src.api.errors import InvalidWebhookUrlError, WebhookNotFoundError
from src.api.webhooks.dto import CreatedWebhook, WebhookChanges, WebhookSettings
from src.core.config.config import Config
from src.core.db.dto.delivery import WebhookDelivery
from src.core.db.dto.webhook import WebhookInfo
from src.core.db.uow import UnitOfWork
from src.core.rules import validate_webhook_url


class WebhookService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker, config: Config) -> None:
        self.uow = uow
        self._access = access
        self._allowed_hosts = config.webhooks.hosts

    async def list_webhooks(self, principal: Principal, project_id: UUID) -> list[WebhookInfo]:
        await self._access.require(principal, project_id, "project.manage")
        return await self.uow.webhooks.for_project(project_id)

    async def create_webhook(
        self, principal: Principal, project_id: UUID, settings: WebhookSettings
    ) -> CreatedWebhook:
        await self._access.require(principal, project_id, "project.manage")
        await self._validate_url(settings.url)
        if await self.uow.tombstones.lock_and_find_deleted((project_id,)) is not None:
            raise ProjectNotFoundError(project_id)
        secret = secrets.token_bytes(32)
        hook_id = uuid7()
        await self.uow.webhooks.add(hook_id, project_id, settings.url, settings.events, secret)
        await self.uow.audit.add(principal.user_id, "webhook.created", hook_id)
        await self.uow.commit()
        return CreatedWebhook(
            webhook=WebhookInfo(
                hook_id, project_id, settings.url, list(settings.events), True, datetime.now(UTC)
            ),
            secret=base64.urlsafe_b64encode(secret).decode(),
        )

    async def update_webhook(
        self, principal: Principal, project_id: UUID, hook_id: UUID, update: WebhookChanges
    ) -> WebhookInfo:
        await self._access.require(principal, project_id, "project.manage")
        if update.url is not None:
            await self._validate_url(update.url)
        changes = {key: value for key, value in asdict(update).items() if value is not None}
        row = await self.uow.webhooks.update(hook_id, project_id, changes)
        if row is None:
            raise WebhookNotFoundError
        if changes:
            await self.uow.commit()
        return row

    async def delete_webhook(self, principal: Principal, project_id: UUID, hook_id: UUID) -> None:
        await self._access.require(principal, project_id, "project.manage")
        if not await self.uow.webhooks.delete(hook_id, project_id):
            raise WebhookNotFoundError
        await self.uow.commit()

    async def test_webhook(self, principal: Principal, hook_id: UUID) -> None:
        project_id = await self._require_manage(principal, hook_id)
        if not await self.uow.webhooks.exists(hook_id, project_id):
            raise WebhookNotFoundError
        payload = MessageV1.event(
            "webhook.test", "notifications", {"project_id": str(project_id)}
        ).model_dump(mode="json")
        await self.uow.deliveries.add_test_webhook(hook_id, payload)
        await self.uow.commit()

    async def list_deliveries(self, principal: Principal, hook_id: UUID) -> list[WebhookDelivery]:
        await self._require_manage(principal, hook_id)
        return await self.uow.deliveries.for_webhook(hook_id)

    async def _require_manage(self, principal: Principal, hook_id: UUID) -> UUID:
        project_id = await self.uow.webhooks.project(hook_id)
        await self.uow.rollback()
        if project_id is None:
            raise WebhookNotFoundError
        await self._access.require(principal, project_id, "project.manage")
        return project_id

    async def _validate_url(self, url: str) -> None:
        try:
            await asyncio.to_thread(validate_webhook_url, url, self._allowed_hosts)
        except ValueError as exc:
            raise InvalidWebhookUrlError(str(exc)) from exc
