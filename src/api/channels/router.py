from datetime import datetime
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Response

from src.api.channels.service import ChannelService
from src.api.security import CurrentUser
from src.core.db.dto.channel import ChannelInfo

router = APIRouter(prefix="/channels", route_class=DishkaRoute)


@router.post("/telegram/link", response_model=None)
async def link(user: CurrentUser, service: FromDishka[ChannelService]) -> dict[str, str | datetime]:
    return await service.link_telegram(user.user_id)


@router.get("", response_model=None)
async def list_channels(
    user: CurrentUser, service: FromDishka[ChannelService]
) -> dict[str, list[ChannelInfo]]:
    return {"items": await service.list_channels(user.user_id)}


@router.delete("/{channel_id}", status_code=204)
async def delete_channel(
    channel_id: UUID, user: CurrentUser, service: FromDishka[ChannelService]
) -> Response:
    await service.delete_channel(user.user_id, channel_id)
    return Response(status_code=204)
