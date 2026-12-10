from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Query, Response

from src.api.inbox.dto import InboxPage
from src.api.inbox.schemas import ReadRequest
from src.api.inbox.service import InboxService
from src.api.security import CurrentUser

router = APIRouter(prefix="/inbox", route_class=DishkaRoute)


@router.get("", response_model=None)
async def list_inbox(
    user: CurrentUser,
    service: FromDishka[InboxService],
    unread: bool | None = None,
    project_id: UUID | None = None,
    cursor: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> InboxPage:
    return await service.list_inbox(user.user_id, unread, project_id, cursor, limit)


@router.get("/unread-count", response_model=None)
async def count(user: CurrentUser, service: FromDishka[InboxService]) -> dict[str, int]:
    return {"unread_count": await service.unread_count(user.user_id)}


@router.post("/read", response_model=None)
async def read(
    body: ReadRequest, user: CurrentUser, service: FromDishka[InboxService]
) -> dict[str, int]:
    return {"updated": await service.read(user.user_id, body.to_dto())}


@router.delete("/{item_id}", status_code=204)
async def delete_item(
    item_id: UUID, user: CurrentUser, service: FromDishka[InboxService]
) -> Response:
    await service.delete_item(user.user_id, item_id)
    return Response(status_code=204)
