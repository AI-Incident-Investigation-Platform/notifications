import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from typing import Any

import httpx
from aiip_kit.access.checker import AccessChecker, DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.messaging.publisher import AmqpPublisher
from aiip_kit.outbox.relay import OutboxRelay
from aiip_kit.service_auth.jwks import JwksKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis
from sqlalchemy import event
from sqlalchemy.engine import Dialect
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.exc import DisconnectionError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import ConnectionPoolEntry, PoolProxiedConnection

from src.api.inbox.service import InboxService
from src.api.preferences.service import PreferencesService
from src.api.webhooks.service import WebhookService
from src.core.config import cfg
from src.core.config.config import Config
from src.core.db.errors import PostgresConnectionRefused
from src.core.db.uow import UnitOfWork
from src.core.notifications.cleanup import ProjectCleanup
from src.core.notifications.delivery_sender import DeliverySender
from src.core.notifications.fanout import NotificationFanout
from src.core.notifications.inbox_live import InboxLive
from src.core.notifications.memberships import MembershipSource
from src.core.notifications.recipients import RecipientSource
from src.core.notifications.relay import NotificationRelay
from src.core.notifications.storm import IncidentStorm
from src.core.security import JwtUserAuthenticator
from src.worker.delivery import DeliveryWorker
from src.worker.events import EventHandler


class _ConnectLoop:
    """Сохраняет ошибки отдельных адресов только при открытии соединения asyncpg."""

    def __init__(self, loop: asyncio.BaseEventLoop) -> None:
        self._loop = loop
        self.opening = True

    def __getattr__(self, name: str) -> object:
        return getattr(self._loop, name)

    async def create_connection(self, *args: Any, **kwargs: Any) -> tuple[asyncio.Transport, Any]:
        if not self.opening:
            return await self._loop.create_connection(*args, **kwargs)
        try:
            return await self._loop.create_connection(*args, **kwargs, all_errors=True)
        except ExceptionGroup as group:
            if len(group.exceptions) == 1:
                raise group.exceptions[0] from None
            if all(isinstance(error, ConnectionRefusedError) for error in group.exceptions):
                raise ConnectionRefusedError from group
            raise


class InfrastructureProvider(Provider):
    scope = Scope.APP

    @provide
    def config(self) -> Config:
        return cfg

    @provide
    async def engine(self, config: Config) -> AsyncGenerator[AsyncEngine]:
        engine = create_async_engine(
            config.database.async_database_url,
            pool_size=config.database.pool_size,
            max_overflow=config.database.max_overflow,
            pool_timeout=config.database.pool_timeout,
        )
        event.listen(engine.sync_engine, "do_connect", self._connect)
        event.listen(engine.sync_engine, "checkout", self._check_connection)
        try:
            yield engine
        finally:
            await engine.dispose()

    @staticmethod
    def _check_connection(
        _: DBAPIConnection, record: ConnectionPoolEntry, proxy: PoolProxiedConnection
    ) -> None:
        """Пул заменит закрытое соединение до выдачи, пока SQL ещё не выполнялся."""
        connection = record.driver_connection
        if connection is not None and connection.is_closed():
            raise DisconnectionError

    @staticmethod
    def _connect(
        dialect: Dialect,
        _: ConnectionPoolEntry,
        args: tuple[object, ...],
        params: dict[str, object],
    ) -> DBAPIConnection:
        # Только открытие соединения: при обрыве во время COMMIT исход записи неизвестен.
        loop = asyncio.get_running_loop()
        adapter = _ConnectLoop(loop) if isinstance(loop, asyncio.BaseEventLoop) else None
        if adapter is not None:
            params = {**params, "loop": adapter}
        try:
            return dialect.connect(*args, **params)
        except ConnectionRefusedError as exc:
            raise PostgresConnectionRefused("postgres") from exc
        finally:
            if adapter is not None:
                adapter.opening = False

    @provide
    def sessions(self, engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
        return async_sessionmaker(engine, expire_on_commit=False)

    @provide(scope=Scope.REQUEST)
    async def session(
        self, sessions: async_sessionmaker[AsyncSession]
    ) -> AsyncIterator[AsyncSession]:
        async with sessions() as session:
            yield session

    @provide
    async def http(self, config: Config) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(
            timeout=config.service.http_timeout, trust_env=False
        ) as client:
            yield client

    @provide
    async def redis(self, config: Config) -> AsyncIterator[Redis]:
        async with Redis.from_url(config.cache.url, decode_responses=True) as client:
            yield client

    @provide
    async def publisher(self, config: Config, redis: Redis) -> AsyncIterator[AmqpPublisher]:
        publisher = AmqpPublisher(config.rabbitmq.url, revisions=redis)
        try:
            yield publisher
        finally:
            await publisher.close()

    relay = provide(NotificationRelay, provides=OutboxRelay)


class SecurityProvider(Provider):
    scope = Scope.APP

    @provide
    def keys(self, http: httpx.AsyncClient, config: Config) -> JwksKeys:
        return JwksKeys(http, f"{config.auth.url.rstrip('/')}/.well-known/jwks.json")

    @provide
    def authenticator(self, keys: JwksKeys, redis: Redis, config: Config) -> JwtUserAuthenticator:
        return JwtUserAuthenticator(keys, redis, config.auth.audience)

    @provide
    def tokens(self, http: httpx.AsyncClient, config: Config) -> AuthServiceTokenProvider:
        return AuthServiceTokenProvider(
            http, config.auth.url, config.auth.client_id, config.auth.client_secret
        )

    recipients = provide(RecipientSource)
    memberships = provide(MembershipSource)

    @provide
    def access(
        self,
        http: httpx.AsyncClient,
        redis: Redis,
        config: Config,
        tokens: AuthServiceTokenProvider,
    ) -> AccessChecker:
        source = HttpAclSource(
            http, config.projects.url, lambda: tokens.token("projects", ["projects.acl.read"])
        )
        return DragonflyAccessChecker(redis, source)


class ServiceProvider(Provider):
    scope = Scope.REQUEST

    uow = provide(UnitOfWork)
    inbox = provide(InboxService)
    preferences = provide(PreferencesService)
    webhooks = provide(WebhookService)
    fanout = provide(NotificationFanout)
    inbox_live = provide(InboxLive)
    storm = provide(IncidentStorm)
    cleanup = provide(ProjectCleanup)
    events = provide(EventHandler)
    delivery_sender = provide(DeliverySender)
    delivery_worker = provide(DeliveryWorker)


providers = (InfrastructureProvider(), SecurityProvider(), ServiceProvider())
