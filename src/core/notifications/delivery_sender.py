import asyncio
from datetime import UTC, datetime

import httpx

from src.core.config.config import Config
from src.core.db.dto.delivery import ClaimedDelivery
from src.core.db.uow import UnitOfWork
from src.core.rules import resolve_webhook_target, sign_webhook, webhook_body


class DeliveryLeaseLostError(Exception):
    """Доставка больше не принадлежит этому воркеру."""


class DeliverySender:
    def __init__(self, uow: UnitOfWork, http: httpx.AsyncClient, config: Config) -> None:
        self.uow = uow
        self._http = http
        self._allowed_hosts = config.webhooks.hosts
        self._webhook_timeout = config.webhooks.webhook_timeout

    async def send(self, delivery: ClaimedDelivery) -> int | None:
        try:
            webhook = await self.uow.webhooks.leased_target(delivery)
            await self.uow.rollback()
            if webhook is None:
                raise DeliveryLeaseLostError
            url, secret, active = webhook
            if not active:
                return 410
            return await self._send_webhook(url, secret, delivery.payload)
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
