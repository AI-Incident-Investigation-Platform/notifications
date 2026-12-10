from fastapi import APIRouter

from src.api.channels.router import router as channels_router
from src.api.inbox.router import router as inbox_router
from src.api.preferences.router import router as preferences_router
from src.api.telegram.router import router as telegram_router
from src.api.webhooks.router import router as webhooks_router

router = APIRouter(prefix="/api/v1")
router.include_router(inbox_router)
router.include_router(preferences_router)
router.include_router(channels_router)
router.include_router(webhooks_router)

internal_router = APIRouter(prefix="/internal/v1")
internal_router.include_router(telegram_router)
