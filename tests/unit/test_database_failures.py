import asyncio
import json
import logging
import ssl
from contextlib import aclosing
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import httpx
import pytest
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.consumer import Consumer
from aiip_kit.messaging.message import MessageV1
from asyncpg.exceptions import DivisionByZeroError, LockNotAvailableError
from fastapi import FastAPI
from sqlalchemy.exc import DBAPIError

from src.api.errors import ApiErrorHandler
from src.core.config.config import Config
from src.core.di import InfrastructureProvider
from src.core.logging import StructuredJsonFormatter
from src.core.middleware import RequestLoggingMiddleware
from src.worker.consumer import consume_events


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-027")
async def test_postgres_connection_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = AsyncMock(side_effect=[ConnectionRefusedError(), ValueError()])
    monkeypatch.setattr(asyncpg, "connect", connect)
    config = Config()
    config.database.postgres_host = "127.0.0.1"
    async with aclosing(InfrastructureProvider().engine(config)) as engines:
        engine = await anext(engines)
        with pytest.raises(DependencyUnavailableError) as failure:
            await engine.connect()
        assert isinstance(failure.value.__cause__, ConnectionRefusedError)
        await check_delivery(monkeypatch, failure.value, True)
        await check_delivery(monkeypatch, DependencyUnavailableError("projects"), False)
        await check_delivery(monkeypatch, ConnectionRefusedError(), False)
        with pytest.raises(ValueError):
            await engine.connect()
        assert connect.await_count == 2

        async def open_socket(*, loop, **kwargs):
            return await loop.create_connection()

        refused = ExceptionGroup("tcp", [ConnectionRefusedError(), ConnectionRefusedError()])
        mixed = ExceptionGroup("tcp", [ConnectionRefusedError(), PermissionError()])
        errors = [mixed, OSError(), FileNotFoundError(), ssl.SSLCertVerificationError()]
        tcp = AsyncMock(side_effect=[refused, *errors])
        monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", tcp)
        monkeypatch.setattr(asyncpg, "connect", open_socket)
        with pytest.raises(DependencyUnavailableError) as multi:
            await engine.connect()
        tcp.assert_awaited_once_with(all_errors=True)
        assert isinstance(multi.value.__cause__, ConnectionRefusedError)
        assert multi.value.__cause__.__cause__ is refused
        for error in errors:
            with pytest.raises(type(error)) as original:
                await engine.connect()
            assert original.value is error


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-026")
@pytest.mark.parametrize(
    ("failure", "transient"),
    [
        (DBAPIError("INSERT", None, LockNotAvailableError()), True),
        (DBAPIError("SELECT FOR UPDATE NOWAIT", None, LockNotAvailableError()), False),
        (DBAPIError(None, None, LockNotAvailableError()), False),
        (DBAPIError("INSERT", None, LockNotAvailableError(), connection_invalidated=True), False),
        (DBAPIError("SELECT", None, DivisionByZeroError()), False),
    ],
)
async def test_database_failure(monkeypatch, failure, transient, caplog):
    app = FastAPI()
    ApiErrorHandler.register(app)
    app.add_middleware(RequestLoggingMiddleware)

    @app.put("/write")
    async def write():
        raise failure

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app, raise_app_exceptions=False), base_url="http://test"
    ) as client:
        response = await client.put("/write")
        assert response.status_code == (503 if transient else 500)
        if transient:
            assert response.json() == {"detail": "Dependency unavailable"}

    (record,) = [r for r in caplog.records if r.name == "src.core.middleware"]
    assert record.levelno == logging.ERROR
    rendered = StructuredJsonFormatter().format(record)
    assert "SELECT" not in rendered and "INSERT" not in rendered
    entry = json.loads(rendered)
    assert entry["event"] == "http.request"
    assert entry["http"]["status_code"] == response.status_code
    if not transient:
        assert entry["error_type"] == "DBAPIError"

    await check_delivery(monkeypatch, failure, transient)


async def check_delivery(monkeypatch, failure, transient):
    connection = MagicMock()
    connection.__aenter__.return_value = connection
    channel = connection.channel.return_value.__aenter__.return_value
    publish = channel.default_exchange.publish
    monkeypatch.setattr("aio_pika.connect_robust", AsyncMock(return_value=connection))
    container = MagicMock()
    scope = container.return_value.__aenter__.return_value
    scope.get = AsyncMock(return_value=AsyncMock(side_effect=failure))
    message = MessageV1.event("invitation.created", "projects", {})

    async def start(consumer):
        incoming = AsyncMock(
            body=message.model_dump_json().encode(),
            headers={},
            message_id=str(message.message_id),
            type=message.type,
            content_type="application/json",
        )
        publish.reset_mock()
        await consumer.handle(incoming)
        if transient:
            publish.assert_awaited_once()
            incoming.ack.assert_awaited_once()
            incoming.reject.assert_not_awaited()
        else:
            publish.assert_not_awaited()
            incoming.ack.assert_not_awaited()
            incoming.reject.assert_awaited_once_with(requeue=False)

    monkeypatch.setattr(Consumer, "start", start)
    async with consume_events(Config(), container):
        pass
