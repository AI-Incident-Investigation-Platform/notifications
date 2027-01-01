from contextlib import aclosing

import pytest
from sqlalchemy import text
from testcontainers.community.postgres import PostgresContainer

from src.core.config.config import Config
from src.core.di import InfrastructureProvider


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-028")
async def test_closed_idle_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_ping(_: object) -> bool:
        raise AssertionError("unexpected pre-ping")

    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        config = Config()
        monkeypatch.setattr(type(config.database), "async_database_url", url)
        async with aclosing(InfrastructureProvider().engine(config)) as engines:
            engine = await anext(engines)
            monkeypatch.setattr(engine.dialect, "do_ping", fail_ping)
            async with engine.connect() as first:
                idle = (await first.get_raw_connection()).driver_connection
            await idle.close()
            async with engine.connect() as second:
                replacement = (await second.get_raw_connection()).driver_connection
                assert replacement is not idle
                assert not replacement.is_closed()
                assert await second.scalar(text("SELECT 1")) == 1
            async with engine.connect() as third:
                assert (await third.get_raw_connection()).driver_connection is replacement
