from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from pydantic import BaseModel, Field, ValidationError

from src.core.config.config import Config


class Recipients(BaseModel):
    acl_version: int = Field(ge=0)
    user_ids: frozenset[UUID]


class RecipientSource:
    def __init__(
        self, http: httpx.AsyncClient, tokens: AuthServiceTokenProvider, config: Config
    ) -> None:
        self._http = http
        self._tokens = tokens
        self._url = f"{config.projects.url.rstrip('/')}/internal/v1/acl/recipients"

    async def fetch(self, project_id: UUID) -> Recipients:
        try:
            token = await self._tokens.token("projects", ["projects.acl.read"])
            response = await self._http.get(
                self._url,
                params={"project_id": str(project_id)},
                headers={"Authorization": f"Bearer {token}"},
            )
            response.raise_for_status()
            return Recipients.model_validate_json(response.content)
        except (httpx.HTTPError, DependencyUnavailableError, ValidationError) as exc:
            raise TransientError("Recipient snapshot unavailable") from exc
