import hashlib
from datetime import datetime
from uuid import UUID

from src.api.errors import ChannelNotFoundError
from src.core.config.config import Config
from src.core.db.dto.channel import ChannelInfo
from src.core.db.uow import UnitOfWork
from src.core.rules import new_link_code


class ChannelService:
    def __init__(self, uow: UnitOfWork, config: Config) -> None:
        self.uow = uow
        self._bot_url = config.telegram.bot_url

    async def link_telegram(self, user_id: UUID) -> dict[str, str | datetime]:
        code, digest, expiry = new_link_code()
        await self.uow.telegram_links.add(user_id, digest, expiry)
        await self.uow.commit()
        return {"code": code, "bot_url": self._bot_url, "expires_at": expiry}

    async def complete_telegram_link(self, code: str, chat_id: str, title: str) -> bool:
        if not code or not chat_id:
            return False
        digest = hashlib.sha256(code.encode()).hexdigest()
        user_id = await self.uow.telegram_links.redeem(digest)
        if user_id is None:
            return False
        await self.uow.channels.add_telegram(user_id, chat_id, title)
        await self.uow.commit()
        return True

    async def list_channels(self, user_id: UUID) -> list[ChannelInfo]:
        return await self.uow.channels.for_user(user_id)

    async def delete_channel(self, user_id: UUID, channel_id: UUID) -> None:
        if not await self.uow.channels.delete(user_id, channel_id):
            raise ChannelNotFoundError
        await self.uow.commit()
