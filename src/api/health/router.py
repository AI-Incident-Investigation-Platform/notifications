from aiip_kit.errors import DependencyUnavailableError
from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

router = APIRouter(route_class=DishkaRoute)


@router.get("/health", include_in_schema=False)
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/ready")
async def ready(engine: FromDishka[AsyncEngine], redis: FromDishka[Redis]) -> dict[str, str]:
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    try:
        available = await redis.ping()
    except (RedisConnectionError, RedisTimeout) as exc:
        raise DependencyUnavailableError("dragonfly") from exc
    if not available:
        raise DependencyUnavailableError("dragonfly")
    return {"status": "ok"}
