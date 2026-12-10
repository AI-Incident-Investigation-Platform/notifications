from uuid import UUID

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.uow import UnitOfWork
from src.core.notifications.inbox_live import InboxLive


class ProjectCleanup:
    def __init__(self, uow: UnitOfWork, live: InboxLive) -> None:
        self.uow = uow
        self._live = live

    async def remove_member(self, message: MessageV1) -> None:
        user_id = UUID(message.data["user_id"])
        project_id = message.project_id
        if project_id is None:
            return
        await self.uow.members.delete(project_id, user_id)
        if await self.uow.inbox_items.delete_member_items(project_id, user_id):
            await self._live.publish_changed(user_id, message)
        await self.uow.preferences.delete_member(project_id, user_id)
        await self.uow.deliveries.delete_member(project_id, user_id)

    async def delete_project(self, message: MessageV1) -> None:
        project_id, version = message.project_id, message.lifecycle_version
        if (
            project_id is None
            or version is None
            or message.producer != "projects"
            or message.data.get("project_id") != str(project_id)
            or message.data.get("lifecycle_version") != version
        ):
            raise ValueError("Некорректное событие удаления проекта")
        await self.uow.tombstones.add(project_id, version)
        for user_id in await self.uow.inbox_items.delete_project_items(project_id):
            await self._live.publish_changed(user_id, message)
        await self.uow.deliveries.delete_project(project_id)
        await self.uow.members.delete_project(project_id)
        await self.uow.preferences.delete_project(project_id)
        await self.uow.webhooks.delete_project(project_id)
        done = message.caused(
            "cleanup.completed",
            "notifications",
            {
                "project_id": str(project_id),
                "lifecycle_version": version,
                "participant": "notifications",
            },
            kind="command",
        )
        await self.uow.publish(done, Destination.command("projects", "cleanup.completed"))
