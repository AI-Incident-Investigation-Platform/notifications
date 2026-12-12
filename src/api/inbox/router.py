from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Query, Response

from src.api.inbox.schemas import InboxPageResponse, ReadRequest, ReadResponse, UnreadCountResponse
from src.api.inbox.service import InboxService
from src.api.security import CurrentUser

router = APIRouter(prefix="/inbox", route_class=DishkaRoute)


@router.get("")
async def list_inbox(
    user: CurrentUser,
    service: FromDishka[InboxService],
    unread: bool | None = None,
    project_id: UUID | None = None,
    cursor: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> InboxPageResponse:
    page = await service.list_inbox(user.user_id, unread, project_id, cursor, limit)
    return InboxPageResponse.model_validate(page, from_attributes=True)


@router.get("/unread-count")
async def count(user: CurrentUser, service: FromDishka[InboxService]) -> UnreadCountResponse:
    return UnreadCountResponse(unread_count=await service.unread_count(user.user_id))


@router.post("/read")
async def read(
    body: ReadRequest, user: CurrentUser, service: FromDishka[InboxService]
) -> ReadResponse:
    return ReadResponse(updated=await service.read(user.user_id, body.to_dto()))


@router.delete("/{item_id}", status_code=204)
async def delete_item(
    item_id: UUID, user: CurrentUser, service: FromDishka[InboxService]
) -> Response:
    await service.delete_item(user.user_id, item_id)
    return Response(status_code=204)
