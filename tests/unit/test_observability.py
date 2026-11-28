import json
import logging
import re
from typing import cast

import httpx
import pytest

from src.api.service import NotificationService
from src.core.logging import StructuredJsonFormatter
from src.main import create_app


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-003")
async def test_request_id_metrics_route_label_and_health_exclusion():
    async def authenticate(_authorization):
        raise AssertionError("Authentication is not needed for probe routes")

    app = create_app(cast(NotificationService, object()), authenticate, "test-secret")

    @app.get("/probe/{item_id}")
    async def probe(item_id: str):
        return {"id": item_id}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        health = await client.get("/health")
        assert health.status_code == 200
        assert "x-request-id" not in health.headers
        response = await client.get("/probe/one")
        assert response.status_code == 200
        assert re.fullmatch(r"[0-9a-f]{32}", response.headers["x-request-id"])
        metrics = await client.get("/metrics")
        assert metrics.status_code == 200
        assert 'path="/probe/{item_id}"' in metrics.text
        assert 'path="/probe/one"' not in metrics.text
        assert 'path="/health"' not in metrics.text


@pytest.mark.case(id="NTF-004")
def test_json_log_contains_safe_observability_fields():
    record = logging.LogRecord("notifications.test", logging.INFO, __file__, 1, "Готово", (), None)
    data = json.loads(StructuredJsonFormatter().format(record))
    assert data["service_name"] == "notifications"
    assert data["level"] == "INFO"
    assert data["trace_id"] == "-"
    assert data["message"] == "Готово"
