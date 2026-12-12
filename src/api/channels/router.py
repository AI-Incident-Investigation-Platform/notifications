from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Response

from src.api.channels.schemas import ChannelsResponse, TelegramLinkResponse
from src.api.channels.service import ChannelService
from src.api.security import CurrentUser
from src.core.notifications.telegram import TelegramLinkService

router = APIRouter(prefix="/channels", route_class=DishkaRoute)


@router.post("/telegram/link")
async def link(user: CurrentUser, service: FromDishka[TelegramLinkService]) -> TelegramLinkResponse:
    result = await service.create(user.user_id)
    return TelegramLinkResponse.model_validate(result, from_attributes=True)


@router.get("")
async def list_channels(user: CurrentUser, service: FromDishka[ChannelService]) -> ChannelsResponse:
    items = await service.list_channels(user.user_id)
    return ChannelsResponse.model_validate({"items": items}, from_attributes=True)


@router.delete("/{channel_id}", status_code=204)
async def delete_channel(
    channel_id: UUID, user: CurrentUser, service: FromDishka[ChannelService]
) -> Response:
    await service.delete_channel(user.user_id, channel_id)
    return Response(status_code=204)
