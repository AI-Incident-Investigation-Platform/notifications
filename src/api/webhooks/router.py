from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Response

from src.api.security import CurrentUser
from src.api.webhooks.dto import CreatedWebhook
from src.api.webhooks.schemas import WebhookCreate, WebhookPatch
from src.api.webhooks.service import WebhookService
from src.core.db.dto.delivery import WebhookDelivery
from src.core.db.dto.webhook import WebhookInfo

router = APIRouter(route_class=DishkaRoute)


@router.get("/projects/{project_id}/webhooks", response_model=None)
async def list_webhooks(
    project_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> dict[str, list[WebhookInfo]]:
    return {"items": await service.list_webhooks(user, project_id)}


@router.post("/projects/{project_id}/webhooks", status_code=201, response_model=None)
async def create_webhook(
    project_id: UUID, body: WebhookCreate, user: CurrentUser, service: FromDishka[WebhookService]
) -> CreatedWebhook:
    return await service.create_webhook(user, project_id, body.to_dto())


@router.patch("/projects/{project_id}/webhooks/{hook_id}", response_model=None)
async def update_webhook(
    project_id: UUID,
    hook_id: UUID,
    body: WebhookPatch,
    user: CurrentUser,
    service: FromDishka[WebhookService],
) -> WebhookInfo:
    return await service.update_webhook(user, project_id, hook_id, body.to_dto())


@router.delete("/projects/{project_id}/webhooks/{hook_id}", status_code=204)
async def delete_webhook(
    project_id: UUID, hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> Response:
    await service.delete_webhook(user, project_id, hook_id)
    return Response(status_code=204)


@router.post("/webhooks/{hook_id}/test", status_code=202, response_model=None)
async def test_webhook(
    hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> dict[str, bool]:
    await service.test_webhook(user, hook_id)
    return {"queued": True}


@router.get("/webhooks/{hook_id}/deliveries", response_model=None)
async def deliveries(
    hook_id: UUID, user: CurrentUser, service: FromDishka[WebhookService]
) -> dict[str, list[WebhookDelivery]]:
    return {"items": await service.list_deliveries(user, hook_id)}
