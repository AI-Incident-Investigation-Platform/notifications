import asyncio
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid7

import aio_pika
import httpx
import jwt
import pytest
from aiip_kit.access.checker import AccessChecker, AclCacheWriter
from aiip_kit.access.model import AclSnapshot, Principal
from aiip_kit.errors import TransientError
from aiip_kit.messaging.amqp import to_amqp
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.jwks import JwksKeys
from cryptography.hazmat.primitives.asymmetric import rsa
from dishka import Provider, Scope, make_async_container
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.datastructures import State
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer

from src.core.config.config import Config, Service, Tracing
from src.core.db.models import deliveries, inbox_items, outbox, project_members, webhooks
from src.core.db.uow import UnitOfWork
from src.core.di import providers
from src.core.notifications.delivery_sender import DeliverySender
from src.core.notifications.recipients import Recipients
from src.main import app


async def wait_until(predicate, timeout=10):
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        if await predicate():
            return
        await asyncio.sleep(0.1)
    raise AssertionError("Expected runtime event was not processed")


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-002")
async def test_runtime_consumes_events_relays_live_and_checks_dragonfly(monkeypatch, snapshot):
    with (
        PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg,
        DockerContainer("rabbitmq:4-management-alpine")
        .with_env("RABBITMQ_DEFAULT_USER", "notifications_test")
        .with_env("RABBITMQ_DEFAULT_PASS", "notifications_test")
        .with_exposed_ports(5672) as rabbit,
        DockerContainer("docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.2")
        .with_command(["dragonfly", "--logtostderr", "--proactor_threads=2", "--maxmemory=768mb"])
        .with_exposed_ports(6379) as dragonfly,
    ):
        database_url = pg.get_connection_url().replace(
            "postgresql+psycopg2://", "postgresql+asyncpg://"
        )
        rabbit_url = (
            f"amqp://notifications_test:notifications_test@{rabbit.get_container_host_ip()}:"
            f"{rabbit.get_exposed_port(5672)}/"
        )
        cache_url = (
            f"redis://{dragonfly.get_container_host_ip()}:{dragonfly.get_exposed_port(6379)}/0"
        )
        monkeypatch.setenv("DATABASE__POSTGRES_HOST", pg.get_container_host_ip())
        monkeypatch.setenv("DATABASE__POSTGRES_PORT", str(pg.get_exposed_port(5432)))
        monkeypatch.setenv("DATABASE__POSTGRES_DB", "notifications_test")
        monkeypatch.setenv(
            "DATABASE__POSTGRES_USERNAME", database_url.split("://", 1)[1].split(":", 1)[0]
        )
        monkeypatch.setenv(
            "DATABASE__POSTGRES_PASSWORD",
            database_url.split(":", 2)[2].split("@", 1)[0],
        )
        monkeypatch.setenv("RABBITMQ__URL", rabbit_url)
        monkeypatch.setenv("CACHE__HOST", dragonfly.get_container_host_ip())
        monkeypatch.setenv("CACHE__PORT", str(dragonfly.get_exposed_port(6379)))
        monkeypatch.setenv("CACHE__PASSWORD", "")
        monkeypatch.setenv("AUTH__CLIENT_SECRET", "test-secret")
        migration = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
            cwd=Path(__file__).resolve().parents[2],
        )
        assert await migration.wait() == 0

        config = Config().model_copy(
            update={
                "service": Service(allowed_origins=frozenset({"http://test"})),
                "tracing": Tracing(enabled=False),
            }
        )
        overrides = Provider(scope=Scope.APP)
        overrides.provide(lambda: config, provides=Config, override=True)
        container = make_async_container(*providers, overrides)
        monkeypatch.setattr(app, "state", State({"dishka_container": container}))
        user_id, session_id, project_id = (uuid7() for _ in range(3))
        snapshot.return_value = Recipients(acl_version=1, user_ids=frozenset({user_id}))
        redis = Redis.from_url(cache_url)
        try:

            async def dragonfly_ready():
                try:
                    return bool(await redis.ping())
                except RedisError:
                    return False

            await wait_until(dragonfly_ready, timeout=20)
            await redis.set(f"auth:session:{session_id}", "active", ex=60)
            now = time.time_ns() // 1_000_000
            acl = AclSnapshot(
                project_id=project_id,
                user_id=user_id,
                project_state="active",
                lifecycle_version=1,
                acl_version=1,
                member_role_key="owner",
                member_version=1,
                role_key="owner",
                role_version=1,
                permissions=frozenset({"project.manage"}),
                observed_at_ms=now,
                fresh_until_ms=now + 5000,
            )
            assert await AclCacheWriter(redis).store(acl) == 3
            principal = Principal(user_id=user_id, session_id=session_id)
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

            async def resolve_key(kid: str):
                return key.public_key() if kid == "test-key" else None

            issued_at = datetime.now(UTC)
            token = jwt.encode(
                {
                    "iss": "auth",
                    "aud": "aiip",
                    "sub": str(user_id),
                    "sid": str(session_id),
                    "iat": issued_at,
                    "exp": issued_at + timedelta(minutes=1),
                },
                key,
                algorithm="RS256",
                headers={"kid": "test-key"},
            )

            async with asyncio.timeout(20):
                rabbit_connection = await aio_pika.connect_robust(
                    rabbit_url, fail_fast=False, reconnect_interval=1
                )
            channel = await rabbit_connection.channel()
            live = await channel.declare_exchange(
                "notifications.live", aio_pika.ExchangeType.TOPIC, durable=True
            )
            live_queue = await channel.declare_queue(exclusive=True, auto_delete=True)
            await live_queue.bind(live, routing_key=f"user.{user_id}")
            try:
                async with app.router.lifespan_context(app):
                    access = await container.get(AccessChecker)
                    assert (await access.require(principal, project_id, "project.manage")).has(
                        "project.manage"
                    )
                    monkeypatch.setattr(await container.get(JwksKeys), "get", resolve_key)
                    sessions = await container.get(async_sessionmaker[AsyncSession])
                    projects = await channel.get_exchange("projects.events")
                    incidents = await channel.get_exchange("incidents.events")
                    member = MessageV1.event(
                        "member.added", "projects", {"user_id": str(user_id)}, project_id=project_id
                    )
                    await projects.publish(to_amqp(member), routing_key=member.type)

                    async def member_recorded():
                        async with sessions() as session:
                            return (
                                await session.scalar(
                                    select(project_members.c.user_id).where(
                                        project_members.c.project_id == project_id,
                                        project_members.c.user_id == user_id,
                                    )
                                )
                                is not None
                            )

                    await wait_until(member_recorded)
                    snapshot.side_effect = [TransientError(), snapshot.return_value]
                    incident = MessageV1.event(
                        "incident.created",
                        "incidents",
                        {"incident": {"id": str(uuid7()), "title": "Live incident"}},
                        project_id=project_id,
                    )
                    await incidents.publish(to_amqp(incident), routing_key=incident.type)

                    async def incident_recorded():
                        async with sessions() as session:
                            return (
                                await session.scalar(
                                    select(func.count())
                                    .select_from(inbox_items)
                                    .where(
                                        inbox_items.c.user_id == user_id,
                                        inbox_items.c.kind == "incident.created",
                                    )
                                )
                                == 1
                            )

                    await wait_until(incident_recorded)
                    attempts = []

                    async def send_webhook(self, item):
                        attempts.append((item.id, item.attempts, time.monotonic()))
                        return 503 if item.attempts == 0 else 204

                    monkeypatch.setattr(DeliverySender, "send", send_webhook)
                    hook_id = uuid7()
                    async with sessions.begin() as session:
                        await session.execute(
                            webhooks.insert().values(
                                id=hook_id,
                                project_id=project_id,
                                url="https://example.org",
                                secret=b"fixture",
                                events=[],
                            )
                        )
                        await UnitOfWork(session).deliveries.add_test_webhook(hook_id, {})
                        assert not attempts

                    async def delivered_webhook():
                        async with sessions() as session:
                            status = await session.scalar(
                                select(deliveries.c.status).where(
                                    deliveries.c.webhook_id == hook_id
                                )
                            )
                            return status == "delivered"

                    await wait_until(delivered_webhook)
                    assert len(attempts) == 2
                    assert attempts[0][0] == attempts[1][0]
                    assert [n for _, n, _ in attempts] == [0, 1]
                    assert attempts[1][2] - attempts[0][2] >= 5
                    received = None

                    async def live_received():
                        nonlocal received
                        received = await live_queue.get(fail=False, timeout=1)
                        return received is not None

                    await wait_until(live_received)
                    assert received is not None
                    assert MessageV1.model_validate_json(received.body).type == "inbox.changed"
                    await received.ack()
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app),
                        base_url="http://test",
                    ) as client:
                        assert (await client.get("/ready")).json() == {"status": "ok"}
                        metrics = (await client.get("/metrics")).text
                        transient = (
                            'notifications_event_duration_seconds_count{outcome="transient"}'
                        )
                        assert transient in metrics
                        assert "notifications_recipient_lookup_seconds_count" in metrics
                        assert "notifications_fanout_recipients_count" in metrics
                        bearer = {"Authorization": f"Bearer {token}"}
                        response = await client.get("/api/v1/inbox/unread-count", headers=bearer)
                        assert response.status_code == 200
                        assert response.json() == {"unread_count": 2}
                        client.cookies.set("access_token", token)
                        read_url = "/api/v1/inbox/read"
                        forbidden = await client.post(read_url, json={"ids": []})
                        assert forbidden.status_code == 403
                        assert forbidden.json() == {"detail": "security.origin_forbidden"}
                        for headers in ({"Origin": "http://test"}, bearer):
                            read = await client.post(read_url, headers=headers, json={"ids": []})
                            assert read.status_code == 200
                            assert read.json() == {"updated": 0}
                        assert await redis.delete(f"auth:session:{session_id}") == 1
                        revoked = await client.get("/api/v1/inbox/unread-count")
                        assert revoked.status_code == 401
                    async with sessions() as session:
                        delivered = await session.scalar(
                            select(func.count())
                            .select_from(outbox)
                            .where(outbox.c.delivered_at.is_not(None))
                        )
                        assert delivered is not None and delivered >= 1
            finally:
                await channel.close()
                await rabbit_connection.close()
        finally:
            await redis.aclose()
