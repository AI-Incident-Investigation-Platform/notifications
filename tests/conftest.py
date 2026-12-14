import os
from unittest.mock import AsyncMock

import pytest

# Application modules are imported during collection.
os.environ["TRACING__ENABLED"] = "false"


@pytest.fixture
def snapshot(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    fetch = AsyncMock()
    monkeypatch.setattr("src.core.notifications.recipients.RecipientSource.fetch", fetch)
    return fetch
