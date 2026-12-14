from fastapi import APIRouter

from src.api.inbox.router import router as inbox_router
from src.api.preferences.router import router as preferences_router
from src.api.webhooks.router import router as webhooks_router

router = APIRouter(prefix="/api/v1")
router.include_router(inbox_router)
router.include_router(preferences_router)
router.include_router(webhooks_router)
