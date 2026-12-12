"""With an owner secret set, only a request carrying it is an open-source server's owner."""

from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import Depends, FastAPI, WebSocketException
from fastapi.testclient import TestClient

from src.server.auth import owner_requests
from src.server.auth.jwt_bearer import get_current_auth_info, verify_jwt_token
from src.server.auth.ws_auth import authenticate_websocket
from src.server.utils.api import get_current_user_id, get_optional_user_id

OWNER = "local-dev-user"
SECRET = "s3cret"
FROM_APP = {"X-LangAlpha-Owner": SECRET}


def _client() -> TestClient:
    app = FastAPI()

    @app.get("/user")
    async def user(user_id: str = Depends(get_current_user_id)):
        return user_id

    @app.get("/jwt")
    async def jwt(user_id: str = Depends(verify_jwt_token)):
        return user_id

    @app.get("/info")
    async def info(auth=Depends(get_current_auth_info)):
        return auth.user_id

    @app.get("/optional")
    async def optional(user_id=Depends(get_optional_user_id)):
        return user_id

    return TestClient(app)


@pytest.fixture
def oss():
    with ExitStack() as stack:
        stack.enter_context(patch("src.server.utils.api.HOST_MODE", "oss"))
        stack.enter_context(patch("src.server.utils.api.LOCAL_DEV_USER_ID", OWNER))
        stack.enter_context(patch("src.server.auth.jwt_bearer.HOST_MODE", "oss"))
        stack.enter_context(patch("src.server.auth.jwt_bearer.LOCAL_DEV_USER_ID", OWNER))
        stack.enter_context(patch("src.server.utils.api.admit_caller", AsyncMock()))
        yield


@pytest.mark.parametrize("path", ["/user", "/jwt", "/info"])
def test_the_owner_fallback_answers_only_the_app(oss, monkeypatch, path):
    monkeypatch.setenv(owner_requests.OWNER_SECRET_ENV, SECRET)
    client = _client()
    assert client.get(path, headers=FROM_APP).json() == OWNER
    for headers in ({}, {"X-LangAlpha-Owner": "guess"}, {"Host": "127.0.0.1"}):
        refused = client.get(path, headers=headers)
        assert refused.status_code == 401
        assert refused.json() == {"detail": owner_requests.refusal()}


@pytest.mark.parametrize("path", ["/user", "/jwt", "/info"])
def test_with_no_secret_set_every_request_is_the_owner(oss, monkeypatch, path):
    monkeypatch.delenv(owner_requests.OWNER_SECRET_ENV, raising=False)
    monkeypatch.delenv("LANGALPHA_DESKTOP_APP", raising=False)
    assert _client().get(path).json() == OWNER


def test_the_app_s_server_without_its_secret_answers_no_one(oss, monkeypatch):
    monkeypatch.delenv(owner_requests.OWNER_SECRET_ENV, raising=False)
    monkeypatch.setenv("LANGALPHA_DESKTOP_APP", "1")
    refused = _client().get("/user")
    assert refused.status_code == 401


def test_an_optional_caller_without_the_secret_is_anonymous(oss, monkeypatch):
    monkeypatch.setenv(owner_requests.OWNER_SECRET_ENV, SECRET)
    client = _client()
    assert client.get("/optional", headers=FROM_APP).json() == OWNER
    assert client.get("/optional").json() is None


@pytest.mark.asyncio
async def test_a_websocket_without_the_secret_is_closed(monkeypatch):
    monkeypatch.setenv(owner_requests.OWNER_SECRET_ENV, SECRET)
    socket = SimpleNamespace(scope={"headers": []}, close=AsyncMock())
    with patch("src.server.auth.ws_auth.HOST_MODE", "oss"), pytest.raises(WebSocketException):
        await authenticate_websocket(socket)
    socket.close.assert_awaited_once()

    socket = SimpleNamespace(scope={"headers": [(b"x-langalpha-owner", SECRET.encode())]})
    with patch("src.server.auth.ws_auth.HOST_MODE", "oss"), patch(
        "src.server.auth.ws_auth.LOCAL_DEV_USER_ID", OWNER
    ):
        assert (await authenticate_websocket(socket)).user_id == OWNER


def _sandbox_host(monkeypatch, sandbox_url: str, *, base: str = "http://localhost:8080"):
    from src.config import env

    monkeypatch.setattr(env, "SERVER_BASE_URL", base)
    monkeypatch.setattr(env, "PUBLIC_APP_URL", base)
    monkeypatch.setattr(env, "SERVER_SANDBOX_URL", sandbox_url)
    monkeypatch.setitem(env.URL_SOURCES, "SERVER_SANDBOX_URL", env.UrlSource("set", sandbox_url))


@pytest.mark.parametrize("secret", [None, SECRET])
def test_a_request_naming_the_computers_own_host_is_never_the_owner(oss, monkeypatch, secret):
    _sandbox_host(monkeypatch, "https://sandbox.example.com")
    monkeypatch.delenv("LANGALPHA_DESKTOP_APP", raising=False)
    if secret:
        monkeypatch.setenv(owner_requests.OWNER_SECRET_ENV, secret)
    else:
        monkeypatch.delenv(owner_requests.OWNER_SECRET_ENV, raising=False)
    client = _client()
    for headers in ({"Host": "sandbox.example.com"}, {"Host": "sandbox.example.com:443", **FROM_APP}):
        refused = client.get("/user", headers=headers)
        assert refused.status_code == 401
    assert client.get("/user", headers={"Host": "localhost:8080", **FROM_APP}).json() == OWNER


def test_a_refusal_at_the_computers_host_is_logged_and_others_are_not(oss, monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    _sandbox_host(monkeypatch, "https://sandbox.example.com")
    monkeypatch.setenv(owner_requests.OWNER_SECRET_ENV, SECRET)
    client = _client()
    client.get("/user", headers={"Host": "localhost:8080"})
    assert not [r for r in caplog.records if r.getMessage().startswith("[guard:")]
    client.get("/jwt", headers={"Host": "sandbox.example.com", **FROM_APP})
    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:")]
    assert line.startswith("[guard:owner.sandbox_host]")
    assert "sandbox.example.com" in line and "SERVER_SANDBOX_URL" in line and "/jwt" in line


@pytest.mark.parametrize(
    ("sandbox_url", "host"),
    [
        ("https://sandbox.example.com", "sandbox.example.com."),
        ("https://sandbox.example.com", "SANDBOX.example.com.:443"),
        ("https://sandbox.example.com.", "sandbox.example.com"),
    ],
)
def test_the_computers_host_written_with_a_trailing_dot_is_still_theirs(
    oss, monkeypatch, sandbox_url, host
):
    """The guard takes ``example.com.`` for ``example.com``, so the owner
    check must too, or the dotted form would reach the owner fallback."""
    _sandbox_host(monkeypatch, sandbox_url)
    monkeypatch.delenv(owner_requests.OWNER_SECRET_ENV, raising=False)
    monkeypatch.delenv("LANGALPHA_DESKTOP_APP", raising=False)
    assert _client().get("/user", headers={"Host": host}).status_code == 401


@pytest.mark.parametrize(
    "sandbox_url",
    [
        # Unset in effect: the app's own host.
        "http://localhost:8080",
        # A loopback name or address is where the owner's browser is too.
        "http://127.0.0.1:8080",
        "http://sandbox.localhost:8080",
    ],
)
def test_a_computers_host_shared_with_the_app_leaves_the_owner_alone(oss, monkeypatch, sandbox_url):
    _sandbox_host(monkeypatch, sandbox_url)
    monkeypatch.delenv(owner_requests.OWNER_SECRET_ENV, raising=False)
    monkeypatch.delenv("LANGALPHA_DESKTOP_APP", raising=False)
    host = sandbox_url.split("//")[1]
    assert _client().get("/user", headers={"Host": host}).json() == OWNER
