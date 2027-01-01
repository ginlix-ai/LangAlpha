"""
Root conftest.py — shared fixtures for all backend tests.

Provides mock database connections, test FastAPI app builder,
and sample data factories.
"""

pytest_plugins = [
    "tests.integration.sandbox.metrics.conftest",
    # deploy, without_finance, installing, hosting, alone: running other
    # packs, parts or hosts.
    "tests.unit.packs.deployment",
    # sample_feature: a feature of the test's own in the catalog.
    "tests.unit.config.catalog",
    # --shard: one of several parts of a suite.
    "tests.shards",
]

import gc
import inspect
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from fastapi import Depends, FastAPI, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from httpx import ASGITransport, AsyncClient

def _loopback_bindable() -> bool:
    import socket

    try:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
    except OSError:
        return False
    return True


def _unix_socket_bindable() -> bool:
    import errno
    import socket
    import tempfile

    try:
        with tempfile.TemporaryDirectory() as folder, socket.socket(socket.AF_UNIX) as probe:
            probe.bind(os.path.join(folder, "s"))
    except OSError as e:
        # Only a refusal is a sandbox; a path too long for a socket is not.
        return e.errno not in (errno.EPERM, errno.EACCES)
    return True


def _ps_runs() -> bool:
    import subprocess

    try:
        return subprocess.run(["ps", "-o", "pid=", "-p", str(os.getpid())], capture_output=True).returncode == 0
    except OSError:
        return False


def _boot_id_readable() -> bool:
    from harness.core.sandbox.wsfiles_transfer_runtime import _boot_id

    return _boot_id() is not None


def _setuid_kept() -> bool:
    import stat
    import tempfile

    try:
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "f")
            open(path, "w").close()
            os.chown(folder, -1, os.getgid())
            os.chown(path, -1, os.getgid())
            os.chmod(path, 0o6755)
            mode = os.stat(path).st_mode
    except OSError:
        return False
    return bool(mode & stat.S_ISUID and mode & stat.S_ISGID)


# What an agent's sandbox may forbid that a test needs from the machine. Codex's
# workspace-write forbids all of them (``boot_id`` is macOS's ``sysctl``, and
# ``setuid`` a chmod that keeps the bits); CI and a plain shell allow them.
_HOST_CAPABILITIES = {
    "loopback": _loopback_bindable,
    "unix_socket": _unix_socket_bindable,
    "ps": _ps_runs,
    "boot_id": _boot_id_readable,
    "setuid": _setuid_kept,
}
_host_allows: dict[str, bool] = {}


_SANDBOX_SKIP = "this sandbox forbids"


def pytest_runtest_setup(item):
    """Skip a ``needs_host`` test the machine cannot run, saying why: in a
    sandbox that forbids a socket or ``ps`` it can only fail, and that red
    read as a broken suite. CI must run every one, so there a missing
    capability fails instead. Each capability is probed once per process."""
    for marker in item.iter_markers("needs_host"):
        for capability in marker.args:
            if capability not in _host_allows:
                _host_allows[capability] = _HOST_CAPABILITIES[capability]()
        missing = ", ".join(c for c in marker.args if not _host_allows[c])
        if missing and os.environ.get("GITHUB_ACTIONS") == "true":
            pytest.fail(f"CI runs every needs_host test, but this runner forbids {missing}")
        if missing:
            pytest.skip(f"{_SANDBOX_SKIP} {missing}; CI runs it")


def pytest_collection_finish():
    """Keep the collected suite out of every garbage collection that follows.

    Collecting it leaves millions of objects, which live as long as the run. A
    full collection walked them all, stopping the process for over a second
    wherever it landed, and for longer on a busy CI runner: a test whose own
    wait was a second or two failed for it. Frozen objects are skipped, so no
    test may call ``gc.unfreeze()`` and leave them thawed.
    """
    gc.collect()
    gc.freeze()


def pytest_terminal_summary(terminalreporter):
    """Say last, where an agent reads, what a sandbox kept from running."""
    skipped = [
        r for r in terminalreporter.stats.get("skipped", []) if _SANDBOX_SKIP in str(getattr(r, "longrepr", ""))
    ]
    if skipped:
        terminalreporter.write_line(
            f"{len(skipped)} tests need what this sandbox forbids (sockets, ps, sysctl or setuid) and were "
            "skipped, not passed: CI runs them, and a run outside the sandbox covers them here.",
            yellow=True,
            bold=True,
        )


def pytest_addhooks(pluginmanager):
    """Drop pytest-rerunfailures where no socket can be bound.

    With xdist installed it opens a loopback server in its ``pytest_configure``,
    on every run, so a sandbox that forbids sockets (an agent's, such as
    Codex's workspace-write) ended each run in an INTERNALERROR before a test
    ran. This conftest registers before any ``pytest_configure`` runs, so the
    plugin is gone by then, in the controller and in every xdist worker. Only
    the integration tier reruns, and it runs without the plugin when it is
    absent.
    """
    if pluginmanager.has_plugin("rerunfailures") and not _loopback_bindable():
        pluginmanager.unregister(name="rerunfailures")


def _selects_live_tiers(markexpr: str, paths: list[str], cwd) -> bool:
    """Whether a run may reach the integration, regression or Yahoo tiers, which
    use the keys, URLs and proxy of the developer's own environment: the marker
    expression pytest applies lets a test marked ``integration`` or
    ``regression`` through, or a path is under ``tests/integration`` or
    ``tests/regression``. In doubt it says live: a live test on the scrubbed
    environment skips quietly for want of its keys, where a unit test handed a
    .env fails loudly."""
    import itertools
    import re
    from pathlib import Path

    from _pytest.mark.expression import Expression

    if not markexpr.strip():
        return True  # no filter: every tier runs
    try:
        compiled = Expression.compile(markexpr)
    except Exception:
        return True
    names = sorted(set(re.findall(r"[A-Za-z_][\w.]*", markexpr)) - {"and", "or", "not"} | {"integration", "regression"})
    if len(names) > 12:
        return True
    for values in itertools.product((False, True), repeat=len(names)):
        marks = dict(zip(names, values))
        if (marks["integration"] or marks["regression"]) and compiled.evaluate(lambda ident, /, **_: marks.get(ident, False)):
            return True
    tests = Path(__file__).resolve().parent
    live_roots = (tests / "integration", tests / "regression")
    for given in paths:
        path = (Path(cwd) / given.split("::")[0]).resolve()
        if any(r == path or r in path.parents for r in live_roots):
            return True
    return False


def _run_selects_live_tiers() -> bool:
    """``_selects_live_tiers`` for this run, read from pytest's own parse of its
    arguments (``addopts``, ``PYTEST_ADDOPTS``, ``-o``, ``-c``, ``@file`` and
    clustered flags included), found on the stack that is importing this file.
    Outside pytest, live."""
    import sys

    from _pytest.config import Config

    frame = sys._getframe()
    while frame is not None:
        for value in frame.f_locals.values():
            ns = getattr(value, "known_args_namespace", None) if isinstance(value, Config) else None
            if ns is not None:
                return _selects_live_tiers(ns.markexpr or "", list(ns.file_or_dir or ()), value.invocation_params.dir)
        frame = frame.f_back
    return True


# Unit tests run on the environment CI runs on, decided here, before any
# ``src`` import; a run that may reach a live tier keeps the developer's
# environment. The controller decides and its xdist workers, whose arguments
# are not the run's, inherit what it decided. LANGALPHA_TEST_LIVE=1 or 0 set
# beforehand decides instead.
_live = os.environ.get("LANGALPHA_TEST_LIVE")
if _live not in ("0", "1"):
    _live = "1" if _run_selects_live_tiers() else "0"
    os.environ["LANGALPHA_TEST_LIVE"] = _live

if _live == "0":
    # ``src.config`` calls ``load_dotenv()``, which read a developer's .env into
    # every test: its provider keys, base URLs and service tokens flipped the
    # catalog request lock, the route refusals and whatever else reads one, so a
    # suite green in CI (which has no .env) went red on any checkout with one.
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    # Endpoint overrides the SDKs fall back to (``src/llms/endpoints.py``), and
    # proxies, which an agent's sandbox sets to route its own traffic: the
    # Claude Code CLI and httpx follow them, so the CLI tests' calls to their
    # fake API on localhost went to the proxy and were refused. The Google flags put
    # every Gemini client on Vertex AI, where a user's own key is refused.
    for _override in (
        "ANTHROPIC_API_URL",
        "OPENAI_BASE_URL",
        "OPENAI_API_BASE",
        "GOOGLE_GENAI_USE_VERTEXAI",
        "GOOGLE_GENAI_USE_ENTERPRISE",
        *(f"{scheme}_proxy" for scheme in ("http", "https", "all")),
        *(f"{scheme}_PROXY" for scheme in ("HTTP", "HTTPS", "ALL")),
    ):
        os.environ.pop(_override, None)

# Runs before any ``src`` import: ``src.config`` calls ``load_dotenv()``, which
# would otherwise pull ``LANGSMITH_TRACING=true`` from a developer's .env and
# bill every test run as a trace. ``load_dotenv`` never overrides a var that is
# already set, so pinning it here wins. Set LANGALPHA_TEST_TRACING=1 to trace
# a run on purpose.
if os.environ.get("LANGALPHA_TEST_TRACING") != "1":
    for _flag in ("LANGSMITH_TRACING", "LANGCHAIN_TRACING_V2", "LANGCHAIN_TRACING"):
        os.environ[_flag] = "false"

# Pinned the same way, so a developer's ``APP_ENV`` (from .env or the shell)
# never layers a gitignored overlay such as ``config.development.yaml`` over
# the committed YAML: tests run on the configuration CI runs on.
os.environ["APP_ENV"] = ""

# A shell running under Claude Code exports both for its own local proxy, and
# the Anthropic client reads them, so every Anthropic model a test builds would
# resolve to that host: the official-host checks (prompt-cache prefixes, native
# compaction, the operator channel) flip and about 65 tests fail. CI sets
# neither; a test that needs one sets it itself. The host is set empty rather
# than removed, since ``load_dotenv()`` would refill a removed one from a
# developer's .env, and every reader of it takes empty for unset
# (``src/llms/endpoints.py``, langchain-anthropic). The token decides nothing
# a test checks.
os.environ["ANTHROPIC_BASE_URL"] = ""
os.environ.pop("ANTHROPIC_AUTH_TOKEN", None)

# LANGALPHA_TEST_PACKS runs the session as a deployment of other packs: a
# comma-separated list, empty for none; unset leaves config.yaml's list. It
# is set before anything loads the packs, since some state is built from them
# at import, so it holds for the whole session and in every xdist worker,
# which inherit the variable and run this file again. Tests marked
# ``pack(...)`` with a pack it leaves out are skipped
# (``tests/unit/packs/deployment.py``).
# LANGALPHA_TEST_PACK_ROOTS adds pack roots the same way, comma-separated
# folders relative to the repository, in place of config.yaml's pack_roots:
# ``LANGALPHA_TEST_PACK_ROOTS=examples/packs LANGALPHA_TEST_PACKS=example``
# runs the sample pack.
_test_pack_roots = os.environ.get("LANGALPHA_TEST_PACK_ROOTS")
if _test_pack_roots is not None:
    import src.config.pack_roots as _pack_roots  # noqa: E402

    _session_roots = _pack_roots.roots_named(_test_pack_roots)
    _pack_roots.pack_roots = lambda: _session_roots

_test_packs = os.environ.get("LANGALPHA_TEST_PACKS")
if _test_packs is not None:
    import src.packs as _packs  # noqa: E402

    _session_packs = tuple(name.strip() for name in _test_packs.split(",") if name.strip())
    _packs.get_packs = lambda: _session_packs
    _packs.load_packs.cache_clear()

# Tests build the agent the server builds: with what the configured packs add
# to it, and the server as its host. A test of the agent alone installs
# nothing for its own duration.
from src.server.agent_runtime import install_agent_runtime  # noqa: E402

install_agent_runtime()


# ---------------------------------------------------------------------------
# Database mocking
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_cursor():
    """AsyncMock cursor with execute/fetchone/fetchall/fetchmany."""
    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=None)
    cursor.fetchall = AsyncMock(return_value=[])
    cursor.fetchmany = AsyncMock(return_value=[])
    cursor.rowcount = 0
    cursor.description = None
    return cursor


@pytest.fixture
def mock_connection(mock_cursor):
    """AsyncMock connection that yields mock_cursor via cursor() context manager."""
    conn = AsyncMock()

    @asynccontextmanager
    async def _cursor_cm(**kwargs):
        yield mock_cursor

    conn.cursor = _cursor_cm

    # Real async-CM for conn.transaction() (savepoint/nested-txn paths). A plain
    # AsyncMock would auto-supply __aexit__ that returns truthy and SWALLOWS
    # exceptions, hiding rollback-on-error behavior; this one re-raises.
    @asynccontextmanager
    async def _transaction_cm(*args, **kwargs):
        yield mock_cursor

    conn.transaction = _transaction_cm
    conn.execute = AsyncMock()
    return conn


@pytest.fixture
def mock_db_connection(mock_connection):
    """
    Patches get_db_connection to yield the mock connection.

    This is the single choke point for all database modules:
    all use `async with get_db_connection() as conn`.
    """

    @asynccontextmanager
    async def _fake_get_db_connection(conn=None):
        # A passed connection is yielded unchanged, as the real one does.
        yield conn if conn is not None else mock_connection

    with patch(
        "src.server.database.pool.get_db_connection",
        new=_fake_get_db_connection,
    ) as mock:
        yield mock_connection


# ---------------------------------------------------------------------------
# FastAPI test app builder
# ---------------------------------------------------------------------------


def create_test_app(*routers) -> FastAPI:
    """
    Create a minimal FastAPI app with given routers, no lifespan.

    - No real DB/Redis/Daytona init (avoids the app's lifespan)
    - Auth bypassed: get_current_user_id returns "test-user-123"
    - Rate limits bypassed: enforce_computer_limit passthrough, and every turn
      admitted (``pin_chat_limit``)
    """
    from src.server.dependencies.usage_limits import (
        ChatAuthResult,
        enforce_computer_limit,
    )
    from src.server.dependencies.principal import Principal, _drive_principal, get_principal
    from src.server.utils.api import get_current_user_id, get_user_id_any_state

    app = FastAPI()
    for router in routers:
        app.include_router(router)

    # Scoped routes follow the pinned session. Dropping the override restores
    # each route's own credential checks, including workspace Drive tokens.
    app.dependency_overrides[get_current_user_id] = lambda: "test-user-123"

    def as_session(resolve):
        async def principal_as_session(
            request: Request,
            credentials: HTTPAuthorizationCredentials | None = Depends(
                HTTPBearer(auto_error=False)
            ),
        ) -> Principal:
            pinned = request.app.dependency_overrides.get(get_current_user_id)
            if pinned is None:
                return await resolve(request, credentials)
            user = pinned()
            return Principal(
                user_id=await user if inspect.isawaitable(user) else user, auth="session"
            )

        return principal_as_session

    for resolve in (get_principal, _drive_principal):
        app.dependency_overrides[resolve] = as_session(resolve)

    async def any_state_as_pinned(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(
            HTTPBearer(auto_error=False)
        ),
    ) -> str:
        pinned = request.app.dependency_overrides.get(get_current_user_id)
        if pinned is None:
            return await get_user_id_any_state(request, credentials)
        user = pinned()
        return await user if inspect.isawaitable(user) else user

    # The routes open to a suspended account follow the same pin.
    app.dependency_overrides[get_user_id_any_state] = any_state_as_pinned

    # Override rate limits
    app.dependency_overrides[enforce_computer_limit] = lambda: "test-user-123"
    pin_chat_limit(app, ChatAuthResult(user_id="test-user-123"))

    return app


def pin_chat_limit(app: FastAPI, result) -> None:
    """Every turn ``app`` admits holds ``result`` (a ``ChatAuthResult``), in
    place of ``chat_limit_for``."""
    from src.server.dependencies.usage_limits import chat_limiter

    async def limit(user_id: str):
        return result

    app.dependency_overrides[chat_limiter] = lambda: limit


@pytest_asyncio.fixture
async def app_client():
    """
    httpx.AsyncClient wrapping a test FastAPI app with all routers.

    Auth is bypassed. No real DB/Redis connections.
    """
    from src.server.app.workspaces import router as workspaces_router

    app = create_test_app(workspaces_router)

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client


# ---------------------------------------------------------------------------
# Service mocks
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_workspace_manager():
    """AsyncMock of WorkspaceManager with common methods."""
    manager = AsyncMock()
    manager.create_workspace = AsyncMock()
    manager.get_session = AsyncMock()
    manager.delete_workspace = AsyncMock()
    manager.start_workspace = AsyncMock()
    manager.archive_workspace = AsyncMock()
    manager.shutdown = AsyncMock()
    return manager


@pytest.fixture
def mock_computer_manager():
    """AsyncMock of ComputerManager, with the surface the computer routes call.

    The router imports the manager inside each handler, so a test patches
    ``src.server.app.computers._computer_manager`` to return this.
    """
    from harness.config.core import DaytonaConfig

    manager = AsyncMock()
    # Plain methods on the manager, which an AsyncMock would make coroutines.
    manager.settings_of = MagicMock(return_value=DaytonaConfig())
    manager.named_tier = MagicMock(
        side_effect=lambda c: (c or {}).get("resource_tier")
    )
    manager.get_session_for_computer = AsyncMock()
    manager.start_computer = AsyncMock()
    manager.stop_computer = AsyncMock()
    manager.archive_computer = AsyncMock()
    manager.set_computer_spec = AsyncMock()
    manager.set_computer_always_on = AsyncMock()
    manager.remove_computer_with_workspaces = AsyncMock(return_value=[])
    manager.move_then_remove = AsyncMock(return_value=None)
    return manager


@pytest.fixture
def mock_redis():
    """AsyncMock Redis client."""
    redis = AsyncMock()
    redis.get = AsyncMock(return_value=None)
    redis.set = AsyncMock()
    redis.delete = AsyncMock()
    redis.exists = AsyncMock(return_value=0)
    redis.pipeline = MagicMock()
    return redis


# ---------------------------------------------------------------------------
# Sample data factories
# ---------------------------------------------------------------------------


@pytest.fixture
def sample_workspace_dict():
    """Factory for workspace DB row dicts."""

    def _make(
        workspace_id=None,
        user_id="test-user-123",
        name="Test Workspace",
        description=None,
        sandbox_id="sandbox-abc",
        status="running",
        mode="ptc",
        sort_order=0,
        **overrides,
    ):
        now = datetime.now(timezone.utc)
        data = {
            "workspace_id": workspace_id or str(uuid.uuid4()),
            "user_id": user_id,
            "name": name,
            "description": description,
            "sandbox_id": sandbox_id,
            "status": status,
            "mode": mode,
            "sort_order": sort_order,
            "created_at": now,
            "updated_at": now,
        }
        data.update(overrides)
        return data

    return _make


@pytest.fixture
def sample_computer_dict():
    """Factory for computer DB row dicts (the shape ``_COMPUTER_COLS`` returns)."""

    def _make(
        computer_id=None,
        user_id="test-user-123",
        kind="daytona",
        name="My computer",
        status="running",
        provider_ref="sandbox-abc",
        is_primary=True,
        resource_tier="standard",
        is_always_on=False,
        root_dir="/home/workspace",
        **overrides,
    ):
        now = datetime.now(timezone.utc)
        data = {
            "computer_id": computer_id or str(uuid.uuid4()),
            "user_id": user_id,
            "kind": kind,
            "provider_ref": provider_ref,
            "name": name,
            "is_primary": is_primary,
            "status": status,
            "resource_tier": resource_tier,
            "is_always_on": is_always_on,
            "platform_secret_version": 0,
            "mcp_config_version": 0,
            "root_dir": root_dir,
            "layout_version": 3,
            "provider_config": {},
            "artifacts": {},
            "last_activity_at": None,
            "stopped_at": None,
            "created_at": now,
            "updated_at": now,
            "config": {},
        }
        data.update(overrides)
        return data

    return _make


@pytest.fixture
def sample_thread_dict():
    """Factory for thread DB row dicts."""

    def _make(
        thread_id=None,
        workspace_id=None,
        user_id="test-user-123",
        title="Test Thread",
        **overrides,
    ):
        now = datetime.now(timezone.utc)
        data = {
            "thread_id": thread_id or str(uuid.uuid4()),
            "workspace_id": workspace_id or str(uuid.uuid4()),
            "user_id": user_id,
            "title": title,
            "is_shared": False,
            "share_token": None,
            "created_at": now,
            "updated_at": now,
        }
        data.update(overrides)
        return data

    return _make
