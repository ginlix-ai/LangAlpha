"""Exercise the personal-agent dependency with just the sample pack loaded."""

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest

from src.server.dependencies.principal import Principal, get_principal
from src.server.pack_api.http import PersonalAgentUserId


@pytest.mark.asyncio
async def test_reading_list_owner_is_available_only_to_the_session_or_own_computer():
    app = FastAPI()

    @app.get("/example/reading-list/owner")
    async def owner(user: PersonalAgentUserId):
        return user

    scopes = ("agent:read", "agent:run")
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        for principal, status in (
            (Principal("reader", "session"), 200),
            (Principal("reader", "computer", scopes=scopes, computer_id="own"), 200),
            (
                Principal(
                    "reader", "computer", scopes=("agent:read",), computer_id="own"
                ),
                403,
            ),
            (Principal("reader", "pat", scopes=scopes), 403),
            (Principal("reader", "oauth", scopes=scopes), 403),
        ):
            app.dependency_overrides[get_principal] = lambda: principal
            result = await client.get("/example/reading-list/owner")
            assert result.status_code == status
            if status == 200:
                assert result.json() == "reader"
