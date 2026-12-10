from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.api.inbox.dto import InboxRead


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
