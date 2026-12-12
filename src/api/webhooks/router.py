from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Response

from src.api.security import CurrentUser
from src.api.webhooks.schemas import (
    CreatedWebhookResponse,
    QueuedWebhookResponse,
    WebhookCreate,
    WebhookDeliveriesResponse,
    WebhookPatch,
    WebhookResponse,
    WebhooksResponse,
)
from src.api.webhooks.service import WebhookService

router = APIRouter(route_class=DishkaRoute)


@router.get("/projects/{project_id}/webhooks")
async def list_webhooks(
    project_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> WebhooksResponse:
    items = await service.list_webhooks(user, project_id)
    return WebhooksResponse.model_validate({"items": items}, from_attributes=True)


@router.post("/projects/{project_id}/webhooks", status_code=201)
async def create_webhook(
    project_id: UUID, body: WebhookCreate, user: CurrentUser, service: FromDishka[WebhookService]
) -> CreatedWebhookResponse:
    created = await service.create_webhook(user, project_id, body.to_dto())
    return CreatedWebhookResponse.model_validate(created, from_attributes=True)


@router.patch("/projects/{project_id}/webhooks/{hook_id}")
async def update_webhook(
    project_id: UUID,
    hook_id: UUID,
    body: WebhookPatch,
    user: CurrentUser,
    service: FromDishka[WebhookService],
) -> WebhookResponse:
    updated = await service.update_webhook(user, project_id, hook_id, body.to_dto())
    return WebhookResponse.model_validate(updated, from_attributes=True)


@router.delete("/projects/{project_id}/webhooks/{hook_id}", status_code=204)
async def delete_webhook(
    project_id: UUID, hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> Response:
    await service.delete_webhook(user, project_id, hook_id)
    return Response(status_code=204)


@router.post("/webhooks/{hook_id}/test", status_code=202)
async def test_webhook(
    hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> QueuedWebhookResponse:
    await service.test_webhook(user, hook_id)
    return QueuedWebhookResponse(queued=True)


@router.get("/webhooks/{hook_id}/deliveries")
async def deliveries(
    hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> WebhookDeliveriesResponse:
    items = await service.list_deliveries(user, hook_id)
    return WebhookDeliveriesResponse.model_validate({"items": items}, from_attributes=True)
