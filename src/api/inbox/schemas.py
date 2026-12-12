from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.api.inbox.dto import InboxRead
from src.api.serialization import IsoDateTime


class ReadRequest(BaseModel):
    ids: list[UUID] | None = Field(default=None, max_length=200)
    before: datetime | None = None

    @model_validator(mode="after")
    def exactly_one(self) -> Self:
        if (self.ids is None) == (self.before is None):
            raise ValueError("Supply exactly one of ids or before")
        return self

    def to_dto(self) -> InboxRead:
        return InboxRead(tuple(self.ids) if self.ids is not None else None, self.before)


class InboxItemResponse(BaseModel):
    id: UUID
    user_id: UUID
    project_id: UUID | None
    source_event_id: UUID
    kind: str
    title: str
    body: str
    target: dict[str, str]
    read_at: IsoDateTime | None
    coalesce_key: str | None
    coalesce_count: int
    created_at: IsoDateTime


class InboxPageResponse(BaseModel):
    items: list[InboxItemResponse]
    next_cursor: str | None


class UnreadCountResponse(BaseModel):
    unread_count: int


class ReadResponse(BaseModel):
    updated: int
