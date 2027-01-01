import asyncio
import json
import logging
import re
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiip_kit.errors import NotAuthenticatedError
from dishka import Provider, Scope, make_async_container
from redis.asyncio import Redis
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.datastructures import State

from src.api.security import principal
from src.core.logging import StructuredJsonFormatter
from src.core.metrics import HTTP_REQUESTS
from src.main import app


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-003")
async def test_request_id_metrics_route_label_and_health_exclusion(monkeypatch):
    async def unauthenticated():
        raise NotAuthenticatedError

    monkeypatch.setitem(app.dependency_overrides, principal, unauthenticated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        health = await client.get("/health")
        assert health.status_code == 200
        assert "x-request-id" not in health.headers
        path = "/api/v1/inbox/019b1fd2-b4a1-71e4-ab09-c8af75ee3fb0"
        response = await client.delete(path)
        assert response.status_code == 401
        assert re.fullmatch(r"[0-9a-f]{32}", response.headers["x-request-id"])
        metrics = await client.get("/metrics")
        assert metrics.status_code == 200
        assert 'path="/api/v1/inbox/{item_id}"' in metrics.text
        assert f'path="{path}"' not in metrics.text
        assert 'path="/health"' not in metrics.text


@pytest.mark.case(id="NTF-004")
def test_json_log_contains_safe_observability_fields():
    record = logging.LogRecord("notifications.test", logging.INFO, __file__, 1, "Готово", (), None)
    data = json.loads(StructuredJsonFormatter().format(record))
    assert data["service_name"] == "notifications"
    assert data["level"] == "INFO"
    assert data["trace_id"] == "-"
    assert data["message"] == "Готово"


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-024")
async def test_ready_dependency_failures(monkeypatch):
    engine = MagicMock(spec=AsyncEngine)
    redis = AsyncMock()
    provider = Provider(scope=Scope.APP)
    provider.provide(lambda: engine, provides=AsyncEngine)
    provider.provide(lambda: redis, provides=Redis)
    container = make_async_container(provider)
    monkeypatch.setattr(app, "state", State({"dishka_container": container}))
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            engine.connect.side_effect = PoolTimeout()
            assert (await client.get("/ready")).status_code == 503
            redis.ping.assert_not_awaited()
            engine.connect.side_effect = None
            redis.ping.side_effect = [RedisTimeout(), False, True, ResponseError(), TimeoutError()]
            for expected in (503, 503, 200):
                assert (await client.get("/ready")).status_code == expected
            with pytest.raises(ResponseError):
                await client.get("/ready")
            with pytest.raises(TimeoutError):
                await client.get("/ready")
    finally:
        await container.close()


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-025")
@pytest.mark.parametrize("stage", ["before", "start", "body"])
async def test_cancelled_response_status(monkeypatch, caplog, stage):
    async def authenticate():
        if stage == "before":
            raise asyncio.CancelledError
        raise NotAuthenticatedError

    async def interrupted(scope, receive, send):
        async def cut(message):
            if message["type"] == f"http.response.{stage}":
                raise asyncio.CancelledError
            await send(message)

        await app(scope, receive, cut)

    def counts():
        return {
            sample.labels["status"]: sample.value
            for metric in HTTP_REQUESTS.collect()
            for sample in metric.samples
            if sample.name == "http_requests_total"
            and sample.labels["method"] == "GET"
            and sample.labels["path"] == "/api/v1/inbox"
        }

    caplog.set_level(logging.INFO, logger="src.core.middleware")
    monkeypatch.setitem(app.dependency_overrides, principal, authenticate)
    expected = 401 if stage == "body" else None
    label = str(expected) if expected else "cancelled"
    totals = counts()
    totals[label] = totals.get(label, 0) + 1
    with pytest.raises(asyncio.CancelledError):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=interrupted), base_url="http://test"
        ) as client:
            await client.get("/api/v1/inbox")
    assert counts() == totals
    (record,) = [r for r in caplog.records if r.name == "src.core.middleware"]
    assert record.event == "http.cancelled"
    assert record.http["status_code"] == expected
