"""What the Drive's service and route tests share: spaces and entries made
with the fields a test does not care about filled in, and a client of the
routes for a caller with the Drive on."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from src.server.database.drive.records import Entry, Space

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def personal(user_id: str = "u", space_id: str = "11111111-1111-4111-8111-111111111111") -> Space:
    return Space(space_id, "personal", user_id, NOW)


def team(
    team_id: str = "t1",
    name: str = "Alpha",
    *,
    space_id: str = "22222222-2222-4222-8222-222222222222",
    org_id: str = "o1",
    folder: str | None = None,
) -> Space:
    return Space(
        space_id, "team", None, NOW, org_id=org_id, team_id=team_id, name=name,
        folder=folder or f"team-{name.lower()}",
    )


def entry(**fields: Any) -> Entry:
    """A live text file at ``a.md``, its head written by no one."""
    defaults: dict[str, Any] = dict(
        entry_id="e1", space_id="s", path="a.md", parent="", name="a.md", kind="file",
        head_seq=1, sha256="0" * 64, size=1, content_type="text/markdown", is_text=True,
        created_at=NOW, modified_at=NOW, changed_seq=1, deleted_at=None, trash_id=None,
        deleted_by=None, modified_by=None,
    )
    return Entry(**(defaults | fields))


@pytest.fixture
def drive_client(monkeypatch) -> Callable[..., AsyncClient]:
    """A client of the Drive routes for a principal, the feature on."""
    from src.server.app.drive import router
    from src.server.dependencies.principal import _drive_principal
    from src.server.services.drive import service as drive
    from tests.conftest import create_test_app

    monkeypatch.setattr(drive, "enabled", AsyncMock(return_value=True))

    def client(principal) -> AsyncClient:
        app = create_test_app(router)
        app.dependency_overrides[_drive_principal] = lambda: principal
        return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

    return client
