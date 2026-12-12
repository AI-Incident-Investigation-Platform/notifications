import asyncio
from datetime import UTC, datetime

import httpx

from src.core.config.config import Config
from src.core.db.dto.delivery import ClaimedDelivery
from src.core.db.uow import UnitOfWork
from src.core.rules import resolve_webhook_target, sign_webhook, webhook_body


class DeliverySender:
    def __init__(self, uow: UnitOfWork, http: httpx.AsyncClient, config: Config) -> None:
        self.uow = uow
        self._http = http
        self._allowed_hosts = config.telegram.webhook_hosts
        self._telegram_token = config.telegram.bot_token
        self._telegram_api_url = config.telegram.api_url.rstrip("/")
        self._telegram_timeout = config.telegram.send_timeout
        self._webhook_timeout = config.telegram.webhook_timeout

    async def send(self, delivery: ClaimedDelivery) -> int | None:
        try:
            if delivery.webhook_id:
                webhook = await self.uow.webhooks.active_target(delivery.webhook_id)
                await self.uow.rollback()
                if webhook is None:
                    return 410
                return await self._send_webhook(*webhook, delivery.payload)
            chat_id = await self.uow.channels.chat_id(delivery.channel_id)
            await self.uow.rollback()
            if chat_id is None or not self._telegram_token:
                return 410
            response = await self._http.post(
                f"{self._telegram_api_url}/bot{self._telegram_token}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": f"{delivery.payload['title']}\n{delivery.payload['body']}",
                },
                timeout=self._telegram_timeout,
                follow_redirects=False,
            )
            return response.status_code
        except httpx.HTTPError, ValueError, KeyError:
            return None

    async def _send_webhook(self, url: str, secret: bytes, payload: dict[str, object]) -> int:
        target = await asyncio.to_thread(resolve_webhook_target, url, self._allowed_hosts)
        body = webhook_body(payload)
        request = self._http.build_request(
            "POST",
            target.url,
            content=body,
            headers={
                "Content-Type": "application/json",
                "Host": target.host,
                "X-AIIP-Signature": sign_webhook(secret, body),
                "X-AIIP-Timestamp": str(int(datetime.now(UTC).timestamp())),
            },
            timeout=self._webhook_timeout,
            extensions={"sni_hostname": target.host},
        )
        response = await self._http.send(request, follow_redirects=False)
        return response.status_code
