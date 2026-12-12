import hashlib
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.config.config import Config
from src.core.db.uow import UnitOfWork
from src.core.rules import new_link_code


@dataclass(frozen=True)
class TelegramLink:
    code: str
    bot_url: str
    expires_at: datetime


class TelegramLinkService:
    def __init__(self, uow: UnitOfWork, config: Config) -> None:
        self.uow = uow
        self._bot_url = config.telegram.bot_url

    async def create(self, user_id: UUID) -> TelegramLink:
        code, digest, expiry = new_link_code()
        await self.uow.telegram_links.add(user_id, digest, expiry)
        await self.uow.commit()
        return TelegramLink(code=code, bot_url=self._bot_url, expires_at=expiry)

    async def complete(self, code: str, chat_id: str, title: str) -> bool:
        if not code or not chat_id:
            return False
        digest = hashlib.sha256(code.encode()).hexdigest()
        user_id = await self.uow.telegram_links.redeem(digest)
        if user_id is None:
            return False
        await self.uow.channels.add_telegram(user_id, chat_id, title)
        await self.uow.commit()
        return True
