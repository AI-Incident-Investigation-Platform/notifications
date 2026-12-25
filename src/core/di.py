from collections.abc import AsyncIterator

import httpx
from aiip_kit.access.checker import AccessChecker, DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.messaging.publisher import AmqpPublisher
from aiip_kit.outbox.relay import OutboxRelay
from aiip_kit.service_auth.jwks import JwksKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.api.inbox.service import InboxService
from src.api.preferences.service import PreferencesService
from src.api.webhooks.service import WebhookService
from src.core.config import cfg
from src.core.config.config import Config
from src.core.db.uow import UnitOfWork
from src.core.notifications.cleanup import ProjectCleanup
from src.core.notifications.delivery_sender import DeliverySender
from src.core.notifications.fanout import NotificationFanout
from src.core.notifications.inbox_live import InboxLive
from src.core.notifications.recipients import RecipientSource
from src.core.notifications.relay import NotificationRelay
from src.core.notifications.storm import IncidentStorm
from src.core.security import JwtUserAuthenticator
from src.worker.delivery import DeliveryWorker
from src.worker.events import EventHandler


class InfrastructureProvider(Provider):
    scope = Scope.APP

    @provide
    def config(self) -> Config:
        return cfg

    @provide
    async def engine(self, config: Config) -> AsyncIterator[AsyncEngine]:
        engine = create_async_engine(
            config.database.async_database_url,
            pool_size=config.database.pool_size,
            max_overflow=config.database.max_overflow,
            pool_timeout=config.database.pool_timeout,
        )
        try:
            yield engine
        finally:
            await engine.dispose()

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
