import asyncio
import base64
import json
import socket
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.checker import AccessChecker, FakeAccessChecker
from aiip_kit.errors import ProjectNotFoundError, TransientError
from aiip_kit.messaging.message import MessageV1
from dishka import Provider, Scope, make_async_container
from sqlalchemy import event, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from starlette.datastructures import State
from testcontainers.community.postgres import PostgresContainer

from src.api.preferences.dto import Preference
from src.api.preferences.service import PreferencesService
from src.api.security import principal as principal_dependency
from src.api.webhooks.dto import WebhookSettings
from src.api.webhooks.service import WebhookService
from src.core.config.config import Config, Webhooks
from src.core.db.models import (
    channels,
    deliveries,
    idempotency_keys,
    inbox_items,
    metadata,
    outbox,
    preferences,
    webhooks,
)
from src.core.db.uow import UnitOfWork
from src.core.di import providers
from src.core.notifications.delivery_sender import DeliverySender
from src.core.notifications.memberships import MembershipSource
from src.core.notifications.recipients import Recipients
from src.core.rules import sign_webhook
from src.core.security.service import AuthenticatedUser
from src.main import app
from src.worker.delivery import DeliveryWorker
from src.worker.events import EventHandler


async def wait_for_lock(engine, task, pid):
    async with asyncio.timeout(5), engine.connect() as observer:
        while not task.done():
            if await observer.scalar(select(func.pg_blocking_pids(pid))):
                return True
        return False


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-020")
async def test_preferences_patch_is_serialized_and_batched():
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            principal = AuthenticatedUser(uuid7(), uuid7(), "synthetic")
            memberships = AsyncMock(spec=MembershipSource)
            memberships.projects.return_value = set()
            ready, resume = asyncio.Event(), asyncio.Event()

            class FirstSession(AsyncSession):
                async def commit(self) -> None:
                    ready.set()
                    await resume.wait()
                    await super().commit()

            async with FirstSession(engine) as first, AsyncSession(engine) as second:
                a = PreferencesService(UnitOfWork(first), memberships)
                b = PreferencesService(UnitOfWork(second), memberships)
                left = Preference(None, "incident.created", ("email",))
                right = Preference(None, "review.created", ("inbox",))
                pid = await second.scalar(select(func.pg_backend_pid()))
                async with asyncio.timeout(10), asyncio.TaskGroup() as group:
                    group.create_task(a.patch_preferences(principal, (left,)))
                    await ready.wait()
                    task = group.create_task(b.patch_preferences(principal, (right,)))
                    blocked = await wait_for_lock(engine, task, pid)
                    resume.set()
                assert set(await b.get_preferences(principal)) == {left, right}
                assert blocked
                queries = []
                event.listen(
                    engine.sync_engine, "before_cursor_execute", lambda *a: queries.append(1)
                )
                expected = {left, right}
                for size in (1, 500):
                    entries = tuple(Preference(uuid7(), left.kind, ()) for _ in range(size))
                    for entry in entries:
                        assert entry.project_id is not None
                        memberships.projects.return_value.add(entry.project_id)
                    queries.clear()
                    await b.patch_preferences(principal, entries)
                    assert len(queries) <= 5
                    expected.update(entries)
                    assert set(await b.get_preferences(principal)) == expected
                hidden = entries[0]
                memberships.projects.return_value.remove(hidden.project_id)
                changed = Preference(entries[1].project_id, left.kind, ("inbox",))
                await b.patch_preferences(principal, (changed,))
                expected.remove(entries[1])
                expected.add(changed)
                assert set(await b.get_preferences(principal)) == expected - {hidden}
                reset = Preference(None, left.kind, None)
                with pytest.raises(ProjectNotFoundError):
                    await b.patch_preferences(principal, (reset, hidden))
                await b.patch_preferences(principal, ())
                memberships.projects.return_value.add(hidden.project_id)
                assert set(await b.get_preferences(principal)) == expected

                def fail_insert(conn, cursor, statement, *args):
                    if statement.startswith("INSERT INTO preferences"):
                        raise RuntimeError("insert failed")

                event.listen(engine.sync_engine, "before_cursor_execute", fail_insert)
                with pytest.raises(RuntimeError, match="insert failed"):
                    await b.patch_preferences(principal, (reset, entries[1]))
                await second.rollback()
                assert set(await b.get_preferences(principal)) == expected


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-031")
async def test_preferences_patch_http(monkeypatch):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            principal = AuthenticatedUser(uuid7(), uuid7(), "synthetic")
            project = uuid7()
            memberships = AsyncMock(return_value={project})
            monkeypatch.setattr(MembershipSource, "projects", memberships)
            overrides = Provider(scope=Scope.APP)
            overrides.provide(
                lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
            )
            container = make_async_container(*providers, overrides)
            cleanup.push_async_callback(container.close)
            monkeypatch.setattr(app, "state", State({"dishka_container": container}))
            monkeypatch.setitem(app.dependency_overrides, principal_dependency, lambda: principal)
            transport = httpx.ASGITransport(app=app)
            client = await cleanup.enter_async_context(
                httpx.AsyncClient(transport=transport, base_url="http://test")
            )
            path = "/api/v1/notification-preferences"
            kind = "review.created"
            default = {"kind": kind, "channels": ["email"]}
            override = {"project_id": str(project), "kind": kind, "channels": []}

            async def patch(items):
                return (await client.patch(path, json={"items": items})).status_code

            assert (await client.put(path, json={"items": []})).status_code == 405
            assert await patch([]) == 204
            assert await patch([default]) == 204
            memberships.assert_not_awaited()
            assert await patch([override]) == 204
            assert await patch([{"kind": kind}]) == 422
            assert await patch([default, {**default, "channels": None}]) == 422
            assert await patch([{**default, "channels": ["email", "email"]}]) == 422
            oversized = [{**override, "project_id": str(uuid7())} for _ in range(501)]
            assert await patch(oversized) == 422
            reset = {**override, "channels": None}
            assert await patch([reset, {**override, "project_id": str(uuid7())}]) == 404
            async with sessions() as session:
                flags = UnitOfWork(session).preferences.channel_flags
                users = (principal.user_id,)
                assert (await flags(users, project, kind))[users[0]] == {
                    "email": False,
                    "inbox": False,
                }
                assert await patch([reset]) == 204
                assert (await flags(users, project, kind))[users[0]] == {
                    "email": True,
                    "inbox": False,
                }
                assert await patch([reset, {**default, "channels": None}]) == 204
                assert (await flags(users, project, kind))[users[0]] == {}
            assert (await client.get(path)).json() == {"items": []}


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-021")
async def test_cleanup_fences_delayed_api_writes(monkeypatch):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            project = uuid7()
            principal = AuthenticatedUser(uuid7(), uuid7(), "synthetic")
            access = FakeAccessChecker()
            access.allow(project, principal.user_id, "project.manage")
            monkeypatch.setattr(
                socket,
                "getaddrinfo",
                lambda host, port, type: [
                    (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", port))
                ],
            )
            config = Config().model_copy(
                update={"webhooks": Webhooks(allowed_hosts="hooks.example.com")}
            )
            async with AsyncSession(engine) as worker, AsyncSession(engine) as api:
                owner = UnitOfWork(worker)
                await owner.lock_project(project)
                await owner.tombstones.add(project, 2)
                pid = await api.scalar(select(func.pg_backend_pid()))
                hooks = WebhookService(UnitOfWork(api), access, config)
                settings = WebhookSettings("https://hooks.example.com/", ("incident.created",))
                task = asyncio.create_task(hooks.create_webhook(principal, project, settings))
                try:
                    blocked = await wait_for_lock(engine, task, pid)
                finally:
                    await owner.commit()
                with pytest.raises(ProjectNotFoundError):
                    await task
                assert blocked
                await api.rollback()
                memberships = AsyncMock(spec=MembershipSource)
                memberships.projects.return_value = {project}
                prefs = PreferencesService(UnitOfWork(api), memberships)
                with pytest.raises(ProjectNotFoundError):
                    await prefs.patch_preferences(
                        principal, (Preference(project, "review.created", ()),)
                    )
                assert not await owner.webhooks.for_project(project)
                assert not await owner.preferences.list(principal.user_id, {project})


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-022")
async def test_webhook_fanout_and_cleanup_batches(snapshot):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            overrides = Provider(scope=Scope.APP)
            overrides.provide(
                lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
            )
            container = make_async_container(*providers, overrides)
            cleanup.push_async_callback(container.close)
            queries = []
            event.listen(engine.sync_engine, "before_cursor_execute", lambda *a: queries.append(1))
            for size in (1, 25):
                project = uuid7()
                users = frozenset(uuid7() for _ in range(size))
                snapshot.return_value = Recipients(acl_version=1, user_ids=users)
                async with sessions.begin() as db:
                    for hook in users:
                        await UnitOfWork(db).webhooks.add(
                            hook, project, "https://example.org", ("incident.created",), b"test"
                        )
                async with sessions() as reader, sessions() as writer:
                    await UnitOfWork(reader).webhooks.subscribers(project, "incident.created")
                    pid = await writer.scalar(select(func.pg_backend_pid()))
                    task = asyncio.create_task(UnitOfWork(writer).webhooks.delete(hook, project))
                    try:
                        blocked = await wait_for_lock(engine, task, pid)
                    finally:
                        await reader.rollback()
                    assert await task
                    await writer.rollback()
                async with container() as scope:
                    handle = await scope.get(EventHandler)
                    queries.clear()
                    await handle(
                        MessageV1.event(
                            "incident.created",
                            "incidents",
                            {},
                            project_id=project,
                            lifecycle_version=1,
                        )
                    )
                    costs = [len(queries)]
                    async with sessions() as db:
                        assert set(await db.scalars(select(deliveries.c.webhook_id))) == users
                        before = await db.scalar(select(func.count()).select_from(outbox))
                        assert before is not None
                    queries.clear()
                    await handle(
                        MessageV1.event(
                            "project.deleting",
                            "projects",
                            {"project_id": str(project), "lifecycle_version": 2},
                            project_id=project,
                            lifecycle_version=2,
                        )
                    )
                    costs.append(len(queries))
                    async with sessions() as db:
                        assert not await db.scalar(select(func.count()).select_from(deliveries))
                        assert (
                            await db.scalar(select(func.count()).select_from(outbox))
                            == before + size + 1
                        )
                        assert not await db.scalar(
                            select(func.count()).select_from(idempotency_keys)
                        )
                    assert max(costs) <= 18
                    assert blocked


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-023")
async def test_paused_webhook_batch_skips_expired_and_reclaimed_items(monkeypatch):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            hook = uuid7()
            ids = [uuid7() for _ in range(3)]
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
                await conn.execute(
                    webhooks.insert().values(
                        id=hook,
                        project_id=uuid7(),
                        url="https://hooks.example.com/",
                        secret=b"fixture",
                        events=["incident.created"],
                    )
                )
                now = await conn.scalar(select(func.clock_timestamp()))
                assert now is not None
                await conn.execute(
                    deliveries.insert(),
                    [
                        {
                            "id": item,
                            "webhook_id": hook,
                            "source_event_id": uuid7(),
                            "payload": {"i": i},
                            "next_attempt_at": now - timedelta(minutes=3 - i),
                        }
                        for i, item in enumerate(ids)
                    ],
                )
            config = Config().model_copy(
                update={"webhooks": Webhooks(allowed_hosts="hooks.example.com")}
            )
            monkeypatch.setattr(
                socket,
                "getaddrinfo",
                lambda host, port, type: [
                    (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", port))
                ],
            )
            entered, resume = asyncio.Event(), asyncio.Event()
            calls: list[int] = []

            async def post(request):
                calls.append(json.loads(request.content)["i"])
                if len(calls) == 1:
                    entered.set()
                    await resume.wait()
                return httpx.Response(204)

            async with (
                AsyncSession(engine) as first,
                AsyncSession(engine) as second,
                httpx.AsyncClient(transport=httpx.MockTransport(post)) as http,
                asyncio.timeout(10),
            ):
                a, b = UnitOfWork(first), UnitOfWork(second)
                one = DeliveryWorker(a, DeliverySender(a, http, config))
                two = DeliveryWorker(b, DeliverySender(b, http, config))
                async with asyncio.TaskGroup() as group:
                    group.create_task(one.run_once())
                    await entered.wait()
                    assert not first.in_transaction()
                    clock = Mock()
                    claimed = await second.scalar(select(func.clock_timestamp()))
                    assert claimed is not None
                    clock.now.return_value = claimed + timedelta(minutes=2)
                    with monkeypatch.context() as skew:
                        skew.setattr("src.worker.delivery.datetime", clock)
                        assert await two.run_once() == 0
                    for item in ids[1:]:
                        await second.execute(
                            update(deliveries)
                            .where(deliveries.c.id == item)
                            .values(lease_until=func.clock_timestamp() - timedelta(seconds=1))
                        )
                        await second.commit()
                        if item == ids[1]:
                            assert await two.run_once() == 1
                    resume.set()
                assert calls == [0, 1]
                assert await two.run_once() == 1
                assert calls == [0, 1, 2]
                assert set(await second.scalars(select(deliveries.c.status))) == {"delivered"}
                assert set(await second.scalars(select(deliveries.c.attempts))) == {1}
                await b.deliveries.add_test_webhook(hook, {"i": 3})
                await b.commit()
                before = await second.scalar(select(func.clock_timestamp()))
                assert before is not None
                clock.now.return_value = before - timedelta(minutes=2)
                monkeypatch.setattr("src.worker.delivery.datetime", clock)
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(lambda _: httpx.Response(503))
                ) as unavailable:
                    worker = DeliveryWorker(b, DeliverySender(b, unavailable, config))
                    assert await worker.run_once() == 1
                retry, after = (
                    await second.execute(
                        select(deliveries.c.next_attempt_at, func.clock_timestamp()).where(
                            deliveries.c.status == "failed"
                        )
                    )
                ).one()
                assert before <= retry - timedelta(seconds=5) <= after


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-019")
async def test_webhook_claim_locks_and_lease_recovery():
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            hook = uuid7()
            ids = [uuid7() for _ in range(21)]
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
                now = await conn.scalar(select(func.clock_timestamp()))
                assert now is not None
                await conn.execute(
                    webhooks.insert().values(
                        id=hook,
                        project_id=uuid7(),
                        url="https://example.org",
                        secret=b"x",
                        events=[],
                    )
                )
                await conn.execute(
                    deliveries.insert(),
                    [
                        {
                            "id": item,
                            "webhook_id": hook,
                            "source_event_id": uuid7(),
                            "payload": {"index": i},
                            "next_attempt_at": now - timedelta(seconds=20 - i),
                        }
                        for i, item in enumerate(ids)
                    ],
                )
            async with AsyncSession(engine) as first, AsyncSession(engine) as second:
                a = UnitOfWork(first).deliveries
                b = UnitOfWork(second).deliveries
                batch = await a.claim()
                assert [item.id for item in batch] == ids[:20]
                assert len({item.token for item in batch}) == 20
                async with asyncio.timeout(5):
                    tail = await b.claim()
                assert [item.id for item in tail] == ids[20:]
                await second.commit()
                await first.rollback()
                before = await second.scalar(select(func.clock_timestamp()))
                assert before is not None
                recovered = await b.claim()
                assert [item.id for item in recovered] == ids[:20]
                await second.commit()
                assert await a.claim() == []
                deadline, after = (
                    await first.execute(
                        select(deliveries.c.lease_until, func.clock_timestamp()).where(
                            deliveries.c.id == ids[0]
                        )
                    )
                ).one()
                assert before <= deadline - timedelta(seconds=30) <= after
                await first.execute(
                    update(deliveries).where(deliveries.c.id.in_(ids[:20])).values(lease_until=now)
                )
                new = await a.claim()
                assert new[0].id == recovered[0].id
                assert new[0].token != recovered[0].token
                await first.commit()
                await b.finish(recovered[0], "delivered", 200, None)
                await second.commit()
                tokens = await first.execute(
                    select(deliveries.c.id, deliveries.c.lease_token).where(
                        deliveries.c.id.in_(ids[:20])
                    )
                )
                assert dict(tokens.tuples().all()) == {item.id: item.token for item in new}


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-018")
async def test_inbox_cursor_ties_and_owner():
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            user, other = uuid7(), uuid7()
            ids = sorted(uuid7() for _ in range(4))
            now = datetime.now(UTC)
            async with AsyncSession(engine) as session:
                await session.execute(
                    inbox_items.insert(),
                    [
                        {
                            "id": item,
                            "user_id": other if item == ids[0] else user,
                            "source_event_id": uuid7(),
                            "kind": "incident.created",
                            "title": "Test",
                            "body": "",
                            "target": {},
                            "created_at": now,
                        }
                        for item in ids
                    ],
                )
                repo = UnitOfWork(session).inbox_items
                first = await repo.page(user, None, None, ids[0], 2)
                assert [item.id for item in first] == [ids[3], ids[2]]
                second = await repo.page(user, None, None, first[-1].id, 2)
                assert [item.id for item in second] == [ids[1]]


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-017")
async def test_concurrent_fanout_across_batch_boundary(snapshot):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            overrides = Provider(scope=Scope.APP)
            overrides.provide(
                lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
            )
            container = make_async_container(*providers, overrides)
            cleanup.push_async_callback(container.close)
            project, muted, email_only, both = (uuid7() for _ in range(4))
            recipients = {uuid7() for _ in range(501)} | {muted, email_only, both}
            snapshot.return_value = Recipients(acl_version=1, user_ids=frozenset(recipients))
            kind = "incident.created"
            async with sessions.begin() as session:
                prefs = UnitOfWork(session).preferences
                await prefs.add(muted, project, kind, "inbox", False)
                await prefs.add(email_only, project, kind, "inbox", False)
                await prefs.add(email_only, project, kind, "email", True)
                await prefs.add(both, None, kind, "inbox", False)
                await prefs.add(both, project, kind, "inbox", True)
                await prefs.add(both, project, kind, "email", True)

            async def handle(message: MessageV1) -> None:
                async with container() as scope:
                    await (await scope.get(EventHandler))(message)

            first = MessageV1.event(kind, "incidents", {}, project_id=project)
            second = MessageV1.event(kind, "incidents", {}, project_id=project)
            await asyncio.gather(handle(first), handle(second), handle(first))
            async with sessions() as session:
                cards = await session.execute(
                    select(inbox_items.c.user_id, inbox_items.c.coalesce_count)
                )
                expected = recipients - {muted, email_only}
                assert sorted(cards.all()) == sorted((uid, 2) for uid in expected)
                rows = await session.execute(select(outbox.c.body, outbox.c.destination))
                live = []
                emails = []
                for body, destination in rows:
                    if body["type"] == "send.bulk":
                        emails.append(body["data"]["user_id"])
                    else:
                        assert body["data"]["unread_count"] == 1
                        live.append((body["causation_id"], destination["routing_key"]))
                assert sorted(emails) == sorted([str(email_only), str(both)])
                assert sorted(live) == sorted(
                    (str(event.message_id), f"user.{uid}")
                    for event in (first, second)
                    for uid in expected
                )


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-016")
async def test_membership_order_and_deleted_storm_card(snapshot):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            overrides = Provider(scope=Scope.APP)
            overrides.provide(
                lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
            )
            container = make_async_container(*providers, overrides)
            cleanup.push_async_callback(container.close)
            project, user, other = uuid7(), uuid7(), uuid7()

            async def handle(message: MessageV1) -> None:
                async with container() as scope:
                    await (await scope.get(EventHandler))(message)

            def membership(action: str, version: int) -> MessageV1:
                return MessageV1.event(
                    action,
                    "projects",
                    {"user_id": str(user)},
                    project_id=project,
                    aggregate_version=version,
                )

            def incident() -> MessageV1:
                return MessageV1.event(
                    "incident.created",
                    "incidents",
                    {"incident_id": str(uuid7())},
                    project_id=project,
                )

            async with sessions.begin() as session:
                await UnitOfWork(session).preferences.add(
                    user, project, "incident.created", "email", True
                )
            first = incident()
            snapshot.side_effect = TransientError()
            with pytest.raises(TransientError):
                await handle(first)
            snapshot.side_effect = None
            snapshot.return_value = Recipients(acl_version=1, user_ids=frozenset({user, other}))
            await handle(first)
            await handle(first)
            async with sessions.begin() as session:
                uow = UnitOfWork(session)
                items = await uow.inbox_items.page(user, None, project, None, 10)
                assert len(items) == 1
                assert await uow.inbox_items.delete_item(user, items[0].id)
            second = incident()
            await handle(second)
            async with sessions() as session:
                items = await UnitOfWork(session).inbox_items.page(user, None, project, None, 10)
                assert len(items) == 1 and items[0].source_event_id == second.message_id
                emails = await session.scalars(
                    select(outbox.c.body).where(outbox.c.body["type"].astext == "send.bulk")
                )
                assert len(emails.all()) == 1
            await handle(membership("member.removed", 2))
            await handle(membership("member.added", 1))
            third = incident()
            with pytest.raises(TransientError):
                await handle(third)
            snapshot.return_value = Recipients(acl_version=2, user_ids=frozenset({other}))
            await handle(third)
            async with sessions() as session:
                repo = UnitOfWork(session).inbox_items
                assert not await repo.page(user, None, project, None, 10)
                assert (await repo.page(other, None, project, None, 10))[0].coalesce_count == 3
            snapshot.return_value = Recipients(acl_version=3, user_ids=frozenset({user, other}))
            await handle(membership("member.added", 3))
            await handle(membership("member.removed", 2))
            async with sessions() as session:
                assert await UnitOfWork(session).inbox_items.unread_count(user) == 1

            # Rejoin is already visible in projects, but remove(4) arrives after the PATCH.
            principal = AuthenticatedUser(user, uuid7(), "synthetic")
            source = AsyncMock(spec=MembershipSource)
            source.projects.return_value = {project}
            default = Preference(None, "review.created", ("email",))
            override = Preference(project, "review.created", ("inbox",))
            async with sessions() as session:
                service = PreferencesService(UnitOfWork(session), source)
                await service.patch_preferences(principal, (default, override))
            await handle(membership("member.removed", 4))
            snapshot.return_value = Recipients(acl_version=5, user_ids=frozenset({user}))
            await handle(membership("member.added", 5))
            await handle(membership("member.removed", 4))

            def review() -> MessageV1:
                return MessageV1.event(
                    "review.created", "incidents", {"user_id": str(user)}, project_id=project
                )

            await handle(review())
            async with sessions() as session:
                uow = UnitOfWork(session)
                assert await uow.inbox_items.unread_count(user) == 2
                assert set(await PreferencesService(uow, source).get_preferences(principal)) == {
                    default,
                    override,
                    Preference(project, "incident.created", ("email",)),
                }
            await handle(membership("member.removed", 6))
            snapshot.return_value = Recipients(acl_version=6, user_ids=frozenset({other}))
            await handle(review())
            async with sessions() as session:
                assert not await UnitOfWork(session).inbox_items.unread_count(user)
                # The original incident email remains queued; neither review added an email.
                email_count = await session.scalar(
                    select(func.count())
                    .select_from(outbox)
                    .where(outbox.c.body["type"].astext == "send.bulk")
                )
                assert email_count == 1
            await handle(
                MessageV1.event(
                    "project.deleting",
                    "projects",
                    {"project_id": str(project), "lifecycle_version": 2},
                    project_id=project,
                    lifecycle_version=2,
                )
            )
            async with sessions() as session:
                service = PreferencesService(UnitOfWork(session), source)
                assert await service.get_preferences(principal) == (default,)


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-015")
async def test_connector_failure_notifies_and_cleanup_ack_is_a_command(snapshot):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(engine.dispose)
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            overrides = Provider(scope=Scope.APP)
            overrides.provide(
                lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
            )
            container = make_async_container(*providers, overrides)
            cleanup.push_async_callback(container.close)

            async def handler(message: MessageV1) -> None:
                async with container() as scope:
                    service = await scope.get(EventHandler)
                    await service(message)

            project_id, user_id, integration_id = (uuid7() for _ in range(3))
            snapshot.return_value = Recipients(acl_version=1, user_ids=frozenset({user_id}))
            member_added = MessageV1.event(
                "member.added", "projects", {"user_id": str(user_id)}, project_id=project_id
            )
            # A failure after inbox acceptance must not prevent retrying the same message ID.
            with pytest.raises(ValueError):
                await handler(member_added.model_copy(update={"data": {"user_id": "invalid"}}))
            await handler(member_added)
            for status in ("disconnected", "connected"):
                await handler(
                    MessageV1.event(
                        "integration.health_changed",
                        "integrations",
                        {"integration_id": str(integration_id), "status": status},
                        project_id=project_id,
                    )
                )
            async with sessions() as session:
                recipients = await session.scalars(
                    select(inbox_items.c.user_id).where(
                        inbox_items.c.kind == "integration.degraded"
                    )
                )
                assert recipients.all() == [user_id]

            await handler(
                MessageV1.event(
                    "project.deleting",
                    "projects",
                    {
                        "project_id": str(project_id),
                        "lifecycle_version": 2,
                        "participants": ["content"],
                    },
                    project_id=project_id,
                    lifecycle_version=2,
                )
            )
            async with sessions() as session:
                assert (
                    await session.scalar(
                        select(inbox_items.c.user_id).where(
                            inbox_items.c.kind == "integration.degraded"
                        )
                    )
                    == user_id
                )
            await handler(
                MessageV1.event(
                    "project.deleting",
                    "projects",
                    {"project_id": str(project_id), "lifecycle_version": 2},
                    project_id=project_id,
                    lifecycle_version=2,
                )
            )
            await handler(
                MessageV1.event(
                    "member.added",
                    "projects",
                    {"user_id": str(user_id)},
                    project_id=project_id,
                    lifecycle_version=1,
                )
            )
            await handler(
                MessageV1.event(
                    "incident.created", "incidents", {}, project_id=project_id, lifecycle_version=1
                )
            )
            async with sessions() as session:
                ack = await session.scalar(
                    select(outbox.c.body).where(outbox.c.body["type"].astext == "cleanup.completed")
                )
                assert ack is not None
                assert ack["kind"] == "command"
                assert ack["data"]["lifecycle_version"] == 2
                assert (
                    await session.scalar(
                        select(func.count())
                        .select_from(inbox_items)
                        .where(inbox_items.c.project_id == project_id)
                    )
                    == 0
                )


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-001")
async def test_inbox_coalescing_and_signed_webhook(monkeypatch, snapshot):
    with PostgresContainer("postgres:17-alpine", dbname="notifications_test") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2://", "postgresql+asyncpg://")
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        user_id, session_id, project_id = (uuid7() for _ in range(3))
        snapshot.return_value = Recipients(acl_version=1, user_ids=frozenset({user_id}))
        principal = AuthenticatedUser(user_id, session_id, "synthetic")
        memberships = AsyncMock(return_value={project_id})
        monkeypatch.setattr(MembershipSource, "projects", memberships)
        access = FakeAccessChecker()
        access.allow(project_id, user_id, "project.manage")
        config = Config().model_copy(
            update={"webhooks": Webhooks(allowed_hosts="hooks.example.com")}
        )
        overrides = Provider(scope=Scope.APP)
        overrides.provide(lambda: config, provides=Config, override=True)
        overrides.provide(
            lambda: sessions, provides=async_sessionmaker[AsyncSession], override=True
        )
        overrides.provide(lambda: access, provides=AccessChecker, override=True)
        container = make_async_container(*providers, overrides)
        monkeypatch.setattr(app, "state", State({"dishka_container": container}))

        async def authenticate():
            return principal

        monkeypatch.setitem(app.dependency_overrides, principal_dependency, authenticate)
        transport = httpx.ASGITransport(app=app)
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port, type: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", port))
            ],
        )
        async with (
            container() as scope,
            httpx.AsyncClient(transport=transport, base_url="http://test") as client,
        ):
            uow = await scope.get(UnitOfWork)
            created = await client.post(
                f"/api/v1/projects/{project_id}/webhooks",
                json={"url": "https://hooks.example.com/receive", "events": ["incident.created"]},
            )
            assert created.status_code == 201, created.text
            webhook_id = created.json()["webhook"]["id"]
            secret = created.json()["secret"]
            listed = await client.get(f"/api/v1/projects/{project_id}/webhooks")
            assert listed.status_code == 200
            assert "secret" not in str(listed.json())
            handler = await scope.get(EventHandler)
            await handler(
                MessageV1.event(
                    "member.added", "projects", {"user_id": str(user_id)}, project_id=project_id
                )
            )
            first = MessageV1.event(
                "incident.created",
                "incidents",
                {"incident_id": str(uuid7()), "status": "open"},
                project_id=project_id,
            )
            await handler(first)
            await handler(first)
            await handler(
                MessageV1.event(
                    "incident.created",
                    "incidents",
                    {"incident_id": str(uuid7()), "status": "open"},
                    project_id=project_id,
                )
            )
            inbox = await client.get("/api/v1/inbox")
            assert inbox.status_code == 200, inbox.text
            incident_items = [
                row for row in inbox.json()["items"] if row["kind"] == "incident.created"
            ]
            assert len(incident_items) == 1
            assert incident_items[0]["title"] == "2 incidents created"
            assert (await client.get("/api/v1/inbox/unread-count")).json()["unread_count"] == 2
            read = await client.post("/api/v1/inbox/read", json={"ids": [incident_items[0]["id"]]})
            assert read.status_code == 200, read.text
            assert read.json()["updated"] == 1
            assert (await client.get("/api/v1/inbox/unread-count")).json()["unread_count"] == 1
            async with sessions() as session:
                queued = (
                    (
                        await session.execute(
                            select(deliveries).where(deliveries.c.webhook_id == webhook_id)
                        )
                    )
                    .mappings()
                    .all()
                )
                assert len(queued) == 2
            seen = []

            def deliver(request):
                seen.append(request)
                assert request.url.host == "93.184.215.14"
                assert request.headers["host"] == "hooks.example.com"
                assert request.extensions["sni_hostname"] == "hooks.example.com"
                assert request.headers["x-aiip-signature"] == sign_webhook(
                    base64.urlsafe_b64decode(secret), request.content
                )
                return httpx.Response(204)

            async with httpx.AsyncClient(transport=httpx.MockTransport(deliver)) as outgoing:
                worker = DeliveryWorker(uow, DeliverySender(uow, outgoing, config))
                assert await worker.run_once() == 2
            assert len(seen) == 2
            async with sessions() as session:
                states = (await session.execute(select(deliveries.c.status))).scalars().all()
                assert states == ["delivered", "delivered"]
            test_request = await client.post(f"/api/v1/webhooks/{webhook_id}/test")
            assert test_request.status_code == 202, test_request.text

            def fail(_request):
                return httpx.Response(503)

            async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as outgoing:
                worker = DeliveryWorker(uow, DeliverySender(uow, outgoing, config))
                assert await worker.run_once() == 1
            async with sessions.begin() as session:
                retry = (
                    (
                        await session.execute(
                            select(deliveries).where(deliveries.c.status == "failed")
                        )
                    )
                    .mappings()
                    .one()
                )
                assert retry["attempts"] == 1
                assert retry["last_status_code"] == 503
                await session.execute(
                    update(deliveries)
                    .where(deliveries.c.id == retry["id"])
                    .values(next_attempt_at=retry["created_at"])
                )
            async with httpx.AsyncClient(transport=httpx.MockTransport(deliver)) as outgoing:
                worker = DeliveryWorker(uow, DeliverySender(uow, outgoing, config))
                assert await worker.run_once() == 1
            async with sessions() as session:
                recovered = await session.scalar(
                    select(deliveries.c.status).where(deliveries.c.id == retry["id"])
                )
                assert recovered == "delivered"
            disabled = await client.patch(
                "/api/v1/notification-preferences",
                json={
                    "items": [
                        {"project_id": str(project_id), "kind": "incident.created", "channels": []}
                    ]
                },
            )
            assert disabled.status_code == 204, disabled.text
            original = (await client.get("/api/v1/notification-preferences")).json()
            duplicate = await client.patch(
                "/api/v1/notification-preferences", json={"items": original["items"] * 2}
            )
            assert duplicate.status_code == 422
            assert original["items"] == [
                {"project_id": str(project_id), "kind": "incident.created", "channels": []}
            ]
            foreign = uuid7()
            items = [
                {"project_id": str(project_id), "kind": kind, "channels": ["inbox"]}
                for kind in ("incident.created", "review.created")
            ]
            items.append({"project_id": str(foreign), "kind": "member.added", "channels": []})
            memberships.reset_mock()
            rejected = await client.patch("/api/v1/notification-preferences", json={"items": items})
            assert rejected.status_code == 404
            memberships.assert_awaited_once_with(principal.access_token)
            assert (await client.get("/api/v1/notification-preferences")).json() == original
            before_count = (await client.get("/api/v1/inbox/unread-count")).json()["unread_count"]
            await handler(
                MessageV1.event(
                    "incident.created",
                    "incidents",
                    {"incident_id": str(uuid7())},
                    project_id=project_id,
                )
            )
            assert (await client.get("/api/v1/inbox/unread-count")).json()[
                "unread_count"
            ] == before_count
            assert (await client.post("/api/v1/channels/telegram/link")).status_code == 404
            assert (await client.get("/api/v1/channels")).status_code == 404
            assert (await client.delete(f"/api/v1/channels/{uuid7()}")).status_code == 404
            assert (await client.post("/internal/v1/telegram/updates")).status_code == 404
            preference = await client.patch(
                "/api/v1/notification-preferences",
                json={
                    "items": [
                        {
                            "project_id": str(project_id),
                            "kind": "investigation.finished",
                            "channels": ["telegram"],
                        }
                    ]
                },
            )
            assert preference.status_code == 422
            legacy_channel, legacy_delivery = uuid7(), uuid7()
            async with sessions.begin() as session:
                await session.execute(
                    channels.insert().values(
                        id=legacy_channel,
                        user_id=user_id,
                        type="telegram",
                        title="Legacy",
                        chat_id="12345",
                    )
                )
                await session.execute(
                    deliveries.insert().values(
                        id=legacy_delivery,
                        channel_id=legacy_channel,
                        source_event_id=uuid7(),
                        payload={"title": "Legacy", "body": "Queued before upgrade"},
                    )
                )
                await session.execute(
                    preferences.insert().values(
                        user_id=user_id,
                        project_id=project_id,
                        project_key=project_id,
                        event_kind="investigation.finished",
                        channel="telegram",
                        enabled=True,
                    )
                )
            listed_preferences = await client.get("/api/v1/notification-preferences")
            assert listed_preferences.status_code == 200
            assert all(
                "telegram" not in item["channels"] for item in listed_preferences.json()["items"]
            )

            def webhook_only(request):
                assert request.url.host == "93.184.215.14"
                return httpx.Response(204)

            async with httpx.AsyncClient(transport=httpx.MockTransport(webhook_only)) as outgoing:
                worker = DeliveryWorker(uow, DeliverySender(uow, outgoing, config))
                assert await worker.run_once() == 1
            async with sessions() as session:
                assert (
                    await session.scalar(
                        select(deliveries.c.attempts).where(deliveries.c.id == legacy_delivery)
                    )
                    == 0
                )
            assert (await client.post(f"/api/v1/webhooks/{webhook_id}/test")).status_code == 202
            async with sessions.begin() as session:
                pending_id = await session.scalar(
                    select(deliveries.c.id).where(
                        deliveries.c.webhook_id == webhook_id,
                        deliveries.c.status == "pending",
                    )
                )
                assert pending_id is not None
                await session.execute(
                    update(deliveries).where(deliveries.c.id == pending_id).values(attempts=9)
                )
            async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as outgoing:
                worker = DeliveryWorker(uow, DeliverySender(uow, outgoing, config))
                assert await worker.run_once() == 1
            async with sessions() as session:
                terminal = (
                    await session.execute(
                        select(deliveries.c.status, deliveries.c.attempts).where(
                            deliveries.c.id == pending_id
                        )
                    )
                ).one()
                assert terminal == ("dead", 10)
            email_only = await client.patch(
                "/api/v1/notification-preferences",
                json={
                    "items": [
                        {
                            "project_id": str(project_id),
                            "kind": "incident.created",
                            "channels": ["email"],
                        }
                    ]
                },
            )
            assert email_only.status_code == 204
            async with sessions.begin() as session:
                await session.execute(
                    update(idempotency_keys)
                    .where(
                        idempotency_keys.c.user_id == user_id,
                        idempotency_keys.c.key == f"incident-storm:{project_id}",
                    )
                    .values(
                        response={
                            "window_start": (datetime.now(UTC) - timedelta(minutes=6)).isoformat(),
                            "count": 1,
                        }
                    )
                )
            async with sessions() as session:
                before_outbox = await session.scalar(select(func.count()).select_from(outbox))
            for _ in range(2):
                await handler(
                    MessageV1.event(
                        "incident.created",
                        "incidents",
                        {"incident_id": str(uuid7())},
                        project_id=project_id,
                    )
                )
            async with sessions() as session:
                after_outbox = await session.scalar(select(func.count()).select_from(outbox))
            assert after_outbox == (before_outbox or 0) + 1

            another_member, invitee = uuid7(), uuid7()
            snapshot.return_value = Recipients(
                acl_version=2, user_ids=frozenset({user_id, another_member})
            )
            await handler(
                MessageV1.event(
                    "member.added",
                    "projects",
                    {"user_id": str(another_member)},
                    project_id=project_id,
                )
            )
            await handler(
                MessageV1.event(
                    "export.completed",
                    "content",
                    {"export_id": str(uuid7()), "requested_by": str(user_id)},
                    project_id=project_id,
                )
            )
            await handler(
                MessageV1.event(
                    "invitation.created",
                    "projects",
                    {"invitation_id": str(uuid7()), "user_id": str(invitee)},
                    project_id=project_id,
                )
            )
            async with sessions() as session:
                export_recipients = set(
                    (
                        await session.execute(
                            select(inbox_items.c.user_id).where(
                                inbox_items.c.kind == "export.ready"
                            )
                        )
                    ).scalars()
                )
                invited_recipients = set(
                    (
                        await session.execute(
                            select(inbox_items.c.user_id).where(
                                inbox_items.c.kind == "invitation.received"
                            )
                        )
                    ).scalars()
                )
            assert export_recipients == {user_id}
            assert invited_recipients == {invitee}
            export_id = str(uuid7())
            failure = MessageV1.event(
                "export.failed",
                "content",
                {
                    "export_id": export_id,
                    "requested_by": str(user_id),
                    "participants": [str(another_member)],
                    "error": "internal details",
                    "summary": "internal details",
                },
                project_id=project_id,
            )
            await handler(failure)
            await handler(failure)
            await handler(
                MessageV1.event(
                    "export.failed", "content", {"export_id": export_id}, project_id=project_id
                )
            )
            async with sessions() as session:
                failed = (
                    await session.execute(
                        select(inbox_items).where(inbox_items.c.kind == "export.failed")
                    )
                ).one()
                assert failed.user_id == user_id
                assert failed.target == {"type": "export", "id": export_id}
                assert "internal details" not in str(failed)
            async with sessions() as session:
                before_removal = await session.scalar(select(func.count()).select_from(outbox))
            await handler(
                MessageV1.event(
                    "member.removed", "projects", {"user_id": str(user_id)}, project_id=project_id
                )
            )
            async with sessions() as session:
                remaining = await session.scalar(
                    select(func.count())
                    .select_from(inbox_items)
                    .where(inbox_items.c.user_id == user_id, inbox_items.c.project_id == project_id)
                )
                after_removal = await session.scalar(select(func.count()).select_from(outbox))
            assert remaining == 0
            assert after_removal == (before_removal or 0) + 1
            access.revoked_sessions.add(session_id)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as revoked_client:
                revoked = await revoked_client.get(f"/api/v1/projects/{project_id}/webhooks")
            assert revoked.status_code == 401
        await container.close()
        await engine.dispose()
