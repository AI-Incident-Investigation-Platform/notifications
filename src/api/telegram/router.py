from typing import Annotated

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header, HTTPException, Request

from src.api.channels.service import ChannelService
from src.core.config.config import Config

router = APIRouter(prefix="/telegram", route_class=DishkaRoute)


@router.post("/updates", response_model=None)
async def telegram_updates(
    request: Request,
    service: FromDishka[ChannelService],
    config: FromDishka[Config],
    x_telegram_bot_api_secret_token: Annotated[str | None, Header()] = None,
) -> dict[str, bool]:
    secret = config.telegram.webhook_secret
    if not secret or x_telegram_bot_api_secret_token != secret:
        raise HTTPException(401, "Invalid Telegram token")
    body = await request.json()
    message = body.get("message") or {}
    chat = message.get("chat") or {}
    text = message.get("text") or ""
    if not isinstance(text, str) or not text.startswith("/start "):
        return {"ok": True}
    return {
        "ok": await service.complete_telegram_link(
            text[7:].strip(),
            str(chat.get("id", "")),
            str(chat.get("title") or chat.get("first_name") or "Telegram"),
        )
    }
