from uuid import UUID

from src.api.errors import ChannelNotFoundError
from src.core.db.dto.channel import ChannelInfo
from src.core.db.uow import UnitOfWork


class ChannelService:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def list_channels(self, user_id: UUID) -> list[ChannelInfo]:
        return await self.uow.channels.for_user(user_id)

    async def delete_channel(self, user_id: UUID, channel_id: UUID) -> None:
        if not await self.uow.channels.delete(user_id, channel_id):
            raise ChannelNotFoundError
        await self.uow.commit()
