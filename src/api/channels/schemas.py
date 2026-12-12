from uuid import UUID

from pydantic import BaseModel

from src.api.serialization import IsoDateTime


class TelegramLinkResponse(BaseModel):
    code: str
    bot_url: str
    expires_at: IsoDateTime


class ChannelResponse(BaseModel):
    id: UUID
    type: str
    title: str
    created_at: IsoDateTime


class ChannelsResponse(BaseModel):
    items: list[ChannelResponse]
