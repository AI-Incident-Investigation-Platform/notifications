from unittest.mock import AsyncMock, MagicMock
from uuid import uuid7

import httpx
import pytest
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError, ProjectNotFoundError
from aiip_kit.messaging.message import MessageV1

from src.api.preferences.dto import Preference
from src.api.preferences.service import PreferencesService
from src.core.config.config import Config
from src.core.notifications.cleanup import ProjectCleanup
from src.core.notifications.fanout import NotificationFanout
from src.core.notifications.memberships import MembershipSource
from src.core.notifications.recipients import Recipients
from src.core.security.service import AuthenticatedUser


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-029")
async def test_preferences_use_current_memberships_before_sql():
    user = AuthenticatedUser(uuid7(), uuid7(), "synthetic")
    ids = [uuid7() for _ in range(500)]
    pages = []
    status = 200

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/projects"
        assert request.headers["Authorization"] == f"Bearer {user.access_token}"
        page = int(request.url.params["page"])
        assert request.url.params["per_page"] == "200"
        pages.append(page)
        return httpx.Response(
            status,
            json={
                "items": [{"id": str(i)} for i in ids[(page - 1) * 200 : page * 200]],
                "page": page,
                "per_page": 200,
                "total": len(ids),
                "pages": (len(ids) + 199) // 200,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        uow = MagicMock()
        uow.preferences = AsyncMock()
        uow.preferences.list.return_value = []
        uow.tombstones.lock_and_find_deleted = AsyncMock(return_value=None)
        uow.commit = AsyncMock()
        service = PreferencesService(uow, MembershipSource(http, Config()))
        for size in (500, 10, 1, 0):
            del ids[size:]
            expected = [1, 2, 3] if size == 500 else [1]
            pages.clear()
            await service.get_preferences(user)
            assert pages == expected
            uow.preferences.list.assert_awaited_with(user.user_id, set(ids))
            pages.clear()
            entries = tuple(Preference(i, "incident.created", ()) for i in ids)
            await service.patch_preferences(user, entries)
            assert pages == (expected if size else [])
            if size:
                assert len(uow.preferences.replace_pairs.await_args.args[1]) == size
        await service.patch_preferences(user, (Preference(None, "review.created", ()),))
        assert not pages
        uow.reset_mock()
        await service.patch_preferences(user, ())
        with pytest.raises(ProjectNotFoundError):
            await service.patch_preferences(user, (Preference(uuid7(), "review.created", None),))
        ids.extend([uuid7()] * 2)
        entries_with_project = (Preference(ids[0], "review.created", ()),)
        with pytest.raises(DependencyUnavailableError):
            await service.patch_preferences(user, entries_with_project)
        status = 503
        with pytest.raises(DependencyUnavailableError):
            await service.get_preferences(user)
        status = 401
        with pytest.raises(NotAuthenticatedError):
            await service.patch_preferences(user, entries_with_project)
        assert not uow.mock_calls


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-030")
async def test_removal_preserves_overrides_without_authorizing_fanout():
    user, project = uuid7(), uuid7()
    uow = MagicMock()
    uow.members = AsyncMock()
    uow.inbox_items = AsyncMock()
    uow.preferences = AsyncMock()
    uow.publish_many = AsyncMock()
    live = AsyncMock()
    config = Config()
    cleanup = ProjectCleanup(uow, live, config)
    fanout = NotificationFanout(uow, live, AsyncMock(), config)
    target = {"user_id": str(user)}
    removed = MessageV1.event("member.removed", "projects", target, project_id=project)
    await cleanup.remove_member(removed)
    uow.members.delete.assert_awaited_once_with(project, user)
    uow.inbox_items.delete_member_items.assert_awaited_once_with(project, user)
    review = MessageV1.event("review.created", "incidents", target, project_id=project)
    await fanout.notify(review.type, review, Recipients(acl_version=2, user_ids=frozenset()))
    assert not uow.preferences.mock_calls
    uow.inbox_items.add.assert_not_awaited()
    uow.publish_many.assert_not_awaited()
    uow.preferences.channel_flags.return_value = {user: {"inbox": False, "email": False}}
    invitation = MessageV1.event("invitation.created", "projects", target, project_id=project)
    await fanout.notify("invitation.received", invitation, None)
    uow.preferences.channel_flags.assert_awaited_once_with((user,), None, "invitation.received")
    await fanout.notify(review.type, review, Recipients(acl_version=3, user_ids=frozenset({user})))
    uow.preferences.channel_flags.assert_awaited_with((user,), project, review.type)
    uow.inbox_items.add.assert_not_awaited()
    uow.publish_many.assert_not_awaited()
