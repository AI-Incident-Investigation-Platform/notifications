import json
import logging
import re

import httpx
import pytest
from aiip_kit.errors import NotAuthenticatedError

from src.api.security import principal
from src.core.logging import StructuredJsonFormatter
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
