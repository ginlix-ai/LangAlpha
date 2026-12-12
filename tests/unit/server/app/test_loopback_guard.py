"""A web page must not reach a server that can run code on its own machine."""

import json
import logging
import re

import pytest

from src.server.app import loopback_guard
from src.server.app.loopback_guard import GuardConfig, LoopbackOriginGuard

_ROUTES = re.compile(r"/api/v1/artifacts/g/")


def _guard(app):
    return LoopbackOriginGuard(
        app,
        config=GuardConfig(
            app_origins=frozenset({"http://localhost:5173", "https://app.example.com"}),
            app_hosts=frozenset({"app.example.com", "backend"}),
        ),
        opaque_origin_routes=_ROUTES,
    )


async def _ask(
    *,
    host: str = "127.0.0.1:9000",
    origin: str | None = None,
    method: str = "POST",
    path: str = "/api/v1/threads/messages",
    kind: str = "http",
    guard: LoopbackOriginGuard | None = None,
) -> tuple[bool, list[dict]]:
    reached: list[bool] = []
    sent: list[dict] = []

    async def app(scope, receive, send):
        reached.append(True)

    async def send(message):
        sent.append(message)

    headers = [(b"host", host.encode())]
    if origin is not None:
        headers.append((b"origin", origin.encode()))
    scope = {
        "type": kind,
        "scheme": "ws" if kind == "websocket" else "http",
        "method": method,
        "path": path,
        "headers": headers,
    }
    guard = guard or _guard(app)
    guard.app = app
    await guard(scope, None, send)
    return bool(reached), sent


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_",
    [
        {},
        {"origin": "http://127.0.0.1:9000"},
        {"host": "localhost:9000", "origin": "http://localhost:9000"},
        {"origin": "http://localhost:5173"},
        {"host": "[::1]:9000"},
        {"origin": "null", "method": "GET", "path": "/api/v1/artifacts/g/abc"},
        {"kind": "websocket", "origin": "http://127.0.0.1:9000"},
        # A Docker computer dialing the host: no browser in it, so no Origin.
        {"host": "host.docker.internal:9000"},
        {"host": "host.docker.internal:9000", "method": "PUT", "path": "/api/v1/livefs/x"},
        {"host": "host.docker.internal:9000", "kind": "websocket"},
        {"host": "host.containers.internal:9000"},
        # A host its URL settings name, or a proxy that rewrites Host.
        {"host": "app.example.com", "origin": "https://app.example.com"},
        {"host": "app.example.com"},
        {"host": "app.example.com.", "origin": "https://app.example.com"},
        {"host": "backend:8000", "origin": "http://localhost:5173"},
        # An address, which no page an attacker serves is same-origin with.
        {"host": "192.168.1.5:8000"},
        {"host": "192.168.1.5:8000", "origin": "http://192.168.1.5:8000"},
        {"host": "10.0.3.7:8000", "method": "GET", "path": "/health"},
        # Loopback names the browser resolves itself (a dev proxy's).
        {"host": "oss.localhost", "origin": "http://oss.localhost"},
        # Names only the local network resolves, with no setting: the app at
        # its own port on the API's host, or through the dev proxy.
        {"host": "nas.local:8000", "origin": "http://nas.local:5173"},
        {"host": "nas.local:8000", "origin": "https://nas.local:5173"},
        {"host": "nas.local:8000"},
        {"host": "nas.local:8000", "method": "GET", "path": "/health"},
        {"host": "myserver:8000", "origin": "http://myserver:5173"},
        {"host": "box.lan:8000", "origin": "http://box.lan:5173"},
        {"host": "api.internal:8000", "origin": "http://api.internal:5173"},
        {"host": "nas.home.arpa:8000", "origin": "http://nas.home.arpa:5173"},
        {"host": "nas.local:5173", "origin": "http://nas.local:5173", "kind": "websocket"},
        {"host": "192.168.1.5:8000", "origin": "http://192.168.1.5:5173"},
        {"host": "backend:8000", "origin": "http://nas.local:5173"},
        {"host": "backend:8000", "origin": "http://192.168.1.5:5173"},
        {"host": "backend:8000", "origin": "http://100.101.102.103:5173"},
        # A private IPv6 address is the local network's, as a private IPv4 one is.
        {"host": "[fd12:3456:789a::5]:8000", "origin": "http://[fd12:3456:789a::5]:5173"},
    ],
)
async def test_the_app_and_local_processes_pass(request_):
    passed, _ = await _ask(**request_)
    assert passed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_",
    [
        # Any site the user visits.
        {"origin": "https://evil.example"},
        # A domain resolving to loopback, which is same-origin to the browser.
        {"host": "rebind.evil.example:9000"},
        {"host": "rebind.evil.example:9000", "origin": "http://rebind.evil.example:9000"},
        # Something the agent serves on another port of this machine.
        {"origin": "http://127.0.0.1:18732"},
        # A sandboxed frame, outside the routes whose URL is the credential.
        {"origin": "null"},
        {"origin": "null", "path": "/api/v1/artifacts/g/abc"},
        {"host": ""},
        # The Docker alias says nothing for a page that names itself.
        {"host": "host.docker.internal:9000", "origin": "https://evil.example"},
        {"host": "host.docker.internal:9000", "origin": "http://host.docker.internal:9000"},
        {"host": "host.docker.internal:9000", "origin": "http://localhost:5173"},
        {"host": "host.containers.internal:9000", "origin": "http://localhost:5173"},
        # Written with a trailing dot, the alias is a name like any other.
        {"host": "host.docker.internal.:9000"},
        # A page served from a public IPv6 address, at the app's port too.
        {"origin": "http://[2606:4700:4700::1111]:5173"},
        {"host": "192.168.1.5:8000", "origin": "http://[2606:4700:4700::1111]:5173"},
        # Another page on the network, or a name the server's operator never set.
        {"host": "192.168.1.5:8000", "origin": "http://192.168.1.66"},
        {"host": "app.example.com", "origin": "https://evil.example"},
        {"host": "backend.evil.example", "method": "GET"},
        {"host": "localhost.evil.example", "method": "GET"},
        {
            "host": "host.docker.internal:9000",
            "origin": "null",
            "method": "GET",
            "path": "/api/v1/artifacts/g/abc",
        },
        # A local-network name takes only its own pages, at the app's port.
        {"host": "nas.local:8000", "origin": "http://evil.example"},
        {"host": "nas.local:8000", "origin": "http://evil.example:5173"},
        {"host": "nas.local:8000", "origin": "http://other.local:5173"},
        {"host": "nas.local:8000", "origin": "http://nas.local:32768"},
        {"host": "nas.local:8000", "origin": "ftp://nas.local:5173"},
        {"host": "192.168.1.5:8000", "origin": "http://192.168.1.5:32768"},
        # A name of the page's own, rebound to this machine.
        {"host": "evil.example:8000", "origin": "http://evil.example:5173"},
        {"host": "evil.example:8000", "origin": "http://evil.example:8000"},
        # A name under a public zone anyone can get a name in.
        {"host": "box.tailnet.ts.net:8000", "origin": "http://box.tailnet.ts.net:5173"},
        # Written with a trailing dot, a name with no dot is looked up publicly.
        {"host": "myserver.:8000"},
        {"host": "myserver:8000", "origin": "http://myserver.:5173"},
        # Read as IPv4 addresses by a browser, so never a name.
        {"host": "2130706433:8000"},
        {"host": "0x7f000001:8000"},
        # Through the proxy, only from a page no internet site can be.
        {"host": "backend:8000", "origin": "http://evil.example:5173"},
        {"host": "backend:8000", "origin": "http://8.8.8.8:5173"},
        {"host": "backend:8000", "origin": "http://nas.local:32768"},
        # A local name that is no listed proxy host passes no other host's page.
        {"host": "myserver:8000", "origin": "http://nas.local:5173"},
        {"host": "127.0.0.1:8000", "origin": "http://nas.local:5173"},
    ],
)
async def test_a_web_page_is_refused(request_):
    passed, sent = await _ask(**request_)
    assert not passed
    assert sent[0]["status"] == 403


@pytest.mark.asyncio
async def test_a_websocket_from_a_web_page_is_closed():
    passed, sent = await _ask(kind="websocket", origin="https://evil.example")
    assert not passed
    assert sent == [{"type": "websocket.close", "code": 1008}]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("request_", "code", "named", "settings"),
    [
        (
            {"host": "nas.example.com:8000", "method": "GET"},
            "host_not_allowed",
            "nas.example.com",
            ("PUBLIC_APP_URL", "SERVER_ALLOWED_HOSTS"),
        ),
        (
            {"origin": "http://box.tailnet.ts.net:5173"},
            "origin_not_allowed",
            "http://box.tailnet.ts.net:5173",
            ("PUBLIC_APP_URL",),
        ),
    ],
)
async def test_a_refusal_names_the_setting_and_the_refused_host(request_, code, named, settings):
    _, sent = await _ask(**request_)
    detail = json.loads(sent[1]["body"])["detail"]
    # Structured, so the app shows the message where it shows any refusal.
    assert detail["code"] == code
    assert named in detail["message"]
    assert all(setting in detail["message"] for setting in settings)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_",
    [
        {"host": "evil.example<script>:8000"},
        {"host": "evil.example\r\n<b>x</b>"},
        {"origin": "http://evil.example<b>:5173"},
        {"host": "a" * 300 + ".example"},
    ],
)
async def test_a_refusal_names_no_value_that_is_not_a_host_name(request_):
    _, sent = await _ask(**request_)
    message = json.loads(sent[1]["body"])["detail"]["message"]
    assert "<" not in message and "a" * 254 not in message
    assert "PUBLIC_APP_URL" in message


def _refusal_logs(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "src.server.app.loopback_guard" and r.levelno == logging.WARNING
    ]


@pytest.fixture(autouse=True)
def _fresh_refusals(monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})


@pytest.mark.asyncio
async def test_each_refused_value_is_logged_once_with_its_remedy(caplog):
    caplog.set_level(logging.WARNING, logger="src.server.app.loopback_guard")
    guard = _guard(None)
    for _ in range(3):
        await _ask(host="nas.example.com:8000", guard=guard)
        await _ask(origin="https://evil.example", guard=guard)
    await _ask(host="other.example.com", guard=guard)
    logged = _refusal_logs(caplog)
    assert len(logged) == 3
    assert "Host 'nas.example.com:8000'" in logged[0] and "SERVER_ALLOWED_HOSTS" in logged[0]
    assert "Origin 'https://evil.example'" in logged[1] and "PUBLIC_APP_URL" in logged[1]
    assert "Host 'other.example.com'" in logged[2]
    assert logged[0].startswith("[guard:host.not_allowed]")
    assert logged[1].startswith("[guard:origin.not_allowed]")
    # Within the minute a fresh guard stays quiet on the same value too.
    await _ask(host="nas.example.com:8000")
    assert len(_refusal_logs(caplog)) == 3


@pytest.mark.asyncio
async def test_a_logged_path_keeps_no_capability(caplog):
    caplog.set_level(logging.WARNING, logger="src.server.app.loopback_guard")
    await _ask(host="nas.example.com", path="/api/v1/wsfiles/g/s3cr3t-grant/x")
    (line,) = _refusal_logs(caplog)
    assert "s3cr3t-grant" not in line and "/api/v1/wsfiles/g/" in line


@pytest.mark.asyncio
async def test_a_logged_value_is_escaped_and_capped(caplog):
    caplog.set_level(logging.WARNING, logger="src.server.app.loopback_guard")
    guard = _guard(None)
    await _ask(host="evil.example\r\nFAKE log line\x1b[31m", guard=guard)
    await _ask(origin="https://" + "a" * 5000, guard=guard)
    forged, long = _refusal_logs(caplog)
    assert "\n" not in forged and "\r" not in forged and "\x1b" not in forged
    assert "\\r\\nFAKE" in forged and "\\x1b" in forged
    assert "a" * 201 not in long and "(truncated)" in long
    assert len(long) < 600


@pytest.mark.asyncio
async def test_distinct_values_past_the_cap_are_suppressed_once(caplog, monkeypatch):
    monkeypatch.setattr(loopback_guard, "_LOGGED_VALUES_CAP", 3)
    caplog.set_level(logging.WARNING, logger="src.server.app.loopback_guard")
    guard = _guard(None)
    for i in range(10):
        await _ask(host=f"h{i}.evil.example", guard=guard)
    logged = _refusal_logs(caplog)
    assert len(logged) == 4
    assert "further values are not logged" in logged[3]
    assert all(line.startswith("[guard:host.not_allowed]") for line in logged)
    assert len(guard._logged) == 3


def test_an_open_source_server_says_what_it_accepts_at_start_up(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="src.server.app.setup")
    client = _served(monkeypatch, "oss", [], allowed_hosts=("nas.local.",))
    # Not while the app is built, before the lifespan configures logging.
    assert not [r for r in caplog.records if "Open-source server" in r.getMessage()]
    said = client.app.state.loopback_guard.describe()
    assert "'nas.local'" in said and "'backend'" not in said and "'localhost'" in said
    assert "'http://localhost:5173'" in said and "'http://127.0.0.1:5173'" in said
    assert _served(monkeypatch, "platform", []).app.state.loopback_guard is None


def _served(
    monkeypatch,
    mode: str,
    origins: list[str],
    allowed_hosts=("backend",),
    loopback_url="http://127.0.0.1:8000",
):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from src.config import env
    from src.server.app import middleware

    monkeypatch.setattr("src.config.settings.HOST_MODE", mode)
    monkeypatch.setattr(env, "SERVER_BASE_URL", "http://localhost:8000")
    monkeypatch.setattr(env, "PUBLIC_APP_URL", "http://localhost:5173")
    monkeypatch.setattr(env, "SERVER_SANDBOX_URL", "")
    monkeypatch.setattr(env, "SERVER_LOOPBACK_URL", loopback_url)
    monkeypatch.setattr(env, "SERVER_ALLOWED_HOSTS", allowed_hosts)
    app = FastAPI()

    @app.api_route("/api/v1/thing", methods=["GET", "POST"])
    async def thing():
        return {"ok": True}

    app.add_middleware(middleware._CORSMiddleware, allow_methods=["*"], **middleware.cors_options(origins))
    middleware._install_loopback_guard(app)
    return TestClient(app, base_url="http://localhost:8000")


@pytest.mark.parametrize("origins", [[], ["*"]])
def test_an_open_source_server_refuses_other_sites_whatever_cors_allows(monkeypatch, origins):
    client = _served(monkeypatch, "oss", origins)
    evil = client.post("/api/v1/thing", headers={"Origin": "https://evil.example"})
    assert evil.status_code == 403
    assert "access-control-allow-origin" not in evil.headers
    rebound = client.get("/api/v1/thing", headers={"Host": "rebind.evil.example:8000"})
    assert rebound.status_code == 403
    # The app, through the dev server's proxy, and a client that is no browser.
    proxied = client.post(
        "/api/v1/thing", headers={"Host": "backend:8000", "Origin": "http://localhost:5173"}
    )
    assert proxied.status_code == 200
    assert client.get("/api/v1/thing").status_code == 200


def test_the_server_s_calls_to_itself_pass_at_a_named_loopback_url(monkeypatch):
    # Report-backs, the PDF renderer and the egress relay call SERVER_LOOPBACK_URL.
    client = _served(monkeypatch, "oss", [], allowed_hosts=(), loopback_url="http://api.example.net:8000")
    assert client.post("/api/v1/thing", headers={"Host": "api.example.net:8000"}).status_code == 200
    assert client.get("/api/v1/thing", headers={"Host": "other.example.net:8000"}).status_code == 403


def test_a_multi_user_server_leaves_origins_to_cors(monkeypatch):
    client = _served(monkeypatch, "platform", [])
    answered = client.get("/api/v1/thing", headers={"Origin": "https://evil.example"})
    assert answered.status_code == 200
    assert "access-control-allow-origin" not in answered.headers
    own = client.get("/api/v1/thing", headers={"Origin": "http://localhost:5173"})
    assert own.headers["access-control-allow-origin"] == "http://localhost:5173"
    assert own.headers["access-control-allow-credentials"] == "true"


def _cors_logs(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "src.server.app.setup" and r.getMessage().startswith("[guard:cors.origin]")
    ]


def test_cors_logs_a_page_origin_it_will_not_answer(monkeypatch, caplog):
    caplog.set_level(logging.WARNING, logger="src.server.app.setup")
    client = _served(monkeypatch, "platform", [])
    for _ in range(2):
        client.get(
            "/api/v1/thing",
            headers={"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site"},
        )
    (line,) = _cors_logs(caplog)
    assert "'https://evil.example'" in line
    assert "allowed_origins" in line and "PUBLIC_APP_URL" in line
    # A preflight from another page is named too.
    client.options(
        "/api/v1/thing",
        headers={"Origin": "https://other.example", "Access-Control-Request-Method": "POST"},
    )
    assert len(_cors_logs(caplog)) == 2


@pytest.mark.parametrize(
    "headers",
    [
        # Allowed, and the app's own origin.
        {"Origin": "http://localhost:5173"},
        # Same host behind a proxy that ends TLS or moves the port.
        {"Host": "app.example.org", "Origin": "https://app.example.org"},
        {"Host": "backend:8000", "X-Forwarded-Host": "app.example.org", "Origin": "https://app.example.org"},
        {"Host": "backend:8000", "Forwarded": 'for=1.2.3.4;host="app.example.org";proto=https', "Origin": "https://app.example.org"},
        # The browser says it is same-origin, whatever the proxy made of Host.
        {"Host": "backend:8000", "Origin": "https://app.example.org", "Sec-Fetch-Site": "same-origin"},
        # No Origin at all: no browser cross-origin request.
        {},
    ],
)
def test_cors_stays_quiet_on_the_app_s_own_requests(monkeypatch, caplog, headers):
    caplog.set_level(logging.WARNING, logger="src.server.app.setup")
    client = _served(monkeypatch, "platform", [])
    client.get("/api/v1/thing", headers=headers)
    assert _cors_logs(caplog) == []


def test_cors_stays_quiet_on_url_credential_routes_and_any_origin(monkeypatch, caplog):
    caplog.set_level(logging.WARNING, logger="src.server.app.setup")
    client = _served(monkeypatch, "platform", [])
    client.get("/api/v1/artifacts/g/code/x", headers={"Origin": "null", "Sec-Fetch-Site": "cross-site"})
    open_client = _served(monkeypatch, "platform", ["*"])
    open_client.get("/api/v1/thing", headers={"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site"})
    assert _cors_logs(caplog) == []


def test_any_origin_never_comes_with_credentials(monkeypatch):
    from src.server.app.middleware import cors_options

    assert cors_options(["*"]) == {"allow_origins": ["*"], "allow_credentials": False}
    client = _served(monkeypatch, "platform", ["*"])
    answered = client.get("/api/v1/thing", headers={"Origin": "https://evil.example"})
    assert answered.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in answered.headers


def test_no_listed_origin_is_the_app_s_own(monkeypatch):
    from src.config import env
    from src.server.app.middleware import cors_options

    monkeypatch.setattr(env, "SERVER_BASE_URL", "https://api.example.com/")
    monkeypatch.setattr(env, "PUBLIC_APP_URL", "https://app.example.com")
    assert cors_options([]) == {
        "allow_origins": ["https://api.example.com", "https://app.example.com"],
        "allow_credentials": True,
    }


def test_the_cors_origins_are_kept_for_the_start_up_log(monkeypatch):
    from fastapi import FastAPI

    from src.config import env
    from src.server.app import middleware

    monkeypatch.setattr(env, "SERVER_BASE_URL", "https://app.example.com")
    monkeypatch.setattr(env, "PUBLIC_APP_URL", "https://app.example.com")
    monkeypatch.setattr(middleware, "get_allowed_origins", lambda: [])
    app = FastAPI()
    middleware.install_middleware(app)
    assert app.state.cors_origins == ["https://app.example.com"]
