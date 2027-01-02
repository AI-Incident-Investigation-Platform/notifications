from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError
from aiip_kit.rate_limit import check_user_budget
from pydantic import BaseModel, Field, ValidationError

from src.core.config.config import Config
from src.core.context import REQUEST_ID_HEADER, log_context


class ProjectRef(BaseModel):
    id: UUID


class ProjectPage(BaseModel):
    items: list[ProjectRef]
    page: int
    per_page: int
    total: int = Field(ge=0)
    pages: int


class MembershipSource:
    def __init__(self, http: httpx.AsyncClient, config: Config) -> None:
        self._http = http
        self._url = f"{config.projects.url.rstrip('/')}/api/v1/projects"

    async def projects(self, access_token: str) -> set[UUID]:
        headers = {"Authorization": f"Bearer {access_token}"}
        if trace_id := (log_context.get() or {}).get("trace_id"):
            headers[REQUEST_ID_HEADER] = str(trace_id)
        size = 200
        ids: set[UUID] = set()
        total = None
        page = 1
        while True:
            try:
                response = await self._http.get(
                    self._url, params={"page": page, "per_page": size}, headers=headers
                )
                if response.status_code == 401:
                    raise NotAuthenticatedError
                check_user_budget(response)
                response.raise_for_status()
                data = ProjectPage.model_validate_json(response.content)
            except (httpx.HTTPError, ValidationError) as exc:
                raise DependencyUnavailableError("projects") from exc
            if total is None:
                total = data.total
            ids.update(item.id for item in data.items)
            if (
                data.page != page
                or data.per_page != size
                or data.total != total
                or data.pages != (total + size - 1) // size
                or len(data.items) != min(size, total - (page - 1) * size)
                or len(ids) != min(page * size, total)
            ):
                raise DependencyUnavailableError("projects")
            if len(ids) == total:
                return ids
            page += 1
