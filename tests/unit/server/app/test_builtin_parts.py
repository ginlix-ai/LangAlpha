"""The server's own domains as parts: what they declare, and how the boot
runs it beside what the packs add."""

from __future__ import annotations

import importlib
import os
import pkgutil
import subprocess
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace

import pytest

import src.packs as packs
from src.packs import Pack, PackError, ServerPart
from src.server import builtin
from src.server.agent_runtime import install_agent_runtime
from src.server.app import lifespan
from src.server.builtin import _singleton


def test_every_domain_module_is_a_part_the_server_runs_under_a_name_no_pack_can_have():
    # A module left out of BUILTIN would never be wired, and nothing else
    # would notice.
    modules = [m.name for m in pkgutil.iter_modules(builtin.__path__) if not m.name.startswith("_")]
    for module in modules:
        part = getattr(importlib.import_module(f"{builtin.__name__}.{module}"), "PACK", None)
        assert isinstance(part, Pack), module
        assert any(part is listed for listed in builtin.BUILTIN), module
        assert part.name == f"server.{module}"
        assert not packs._is_pack_name(part.name)

    assert len(builtin.BUILTIN) == len(modules)


def test_reading_the_parts_imports_none_of_the_server():
    # In a clean interpreter: this process has imported the server already.
    # The packs read the server's own parts wherever a field is asked of
    # them, and the boot reads them before any router is built.
    probe = (
        "import sys, src.server.builtin as b\n"
        "assert b.BUILTIN and b.server_parts()\n"
        "loaded = sorted(\n"
        "    m for m in sys.modules\n"
        "    if m.startswith('src.server.') and not m.startswith('src.server.builtin')\n"
        ")\n"
        "assert not loaded, loaded[:5]\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "APP_ENV"}
    done = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, timeout=120, env=env
    )
    assert done.returncode == 0, done.stderr


class _Singletons:
    """Every singleton a service names, made up, recording its calls."""

    def __init__(self, *, start_fails: int | None = None, stop_fails: int | None = None):
        self.log: list[str] = []
        self._starts = self._stops = 0
        self._start_fails, self._stop_fails = start_fails, stop_fails

    def import_module(self, module: str):
        return self

    def __getattr__(self, name: str):
        singletons = self

        class Singleton:
            @staticmethod
            def get_instance():
                return Singleton()

            def start(self) -> None:
                singletons.log.append(f"start {name}")
                singletons._starts += 1
                if singletons._starts == singletons._start_fails:
                    raise RuntimeError(f"{name} would not start")

            async def stop(self) -> None:
                singletons.log.append(f"stop {name}")
                singletons._stops += 1
                if singletons._stops == singletons._stop_fails:
                    raise RuntimeError(f"{name} would not stop")

        return Singleton


def _count_services() -> int:
    return sum(len(part.services) for part in builtin.server_parts())


@pytest.mark.asyncio
async def test_the_servers_own_services_start_in_order_and_stop_in_reverse(monkeypatch):
    made = _Singletons()
    monkeypatch.setattr(_singleton, "importlib", made)

    services = AsyncExitStack()
    await lifespan._enter_services(builtin.server_parts(), services)
    started = [line.removeprefix("start ") for line in made.log]
    assert len(started) == _count_services()
    assert "RuntimeUpgradeScanner" in started
    # The stream sweep and the wake listener first, so every service started
    # after the listener has stopped before it does.
    assert started[:2] == ["StreamRetentionSweeper", "ThreadWakeListener"]

    await services.aclose()
    assert made.log[len(started) :] == [f"stop {name}" for name in reversed(started)]


@pytest.mark.asyncio
async def test_a_service_that_will_not_start_or_stop_leaves_the_rest_and_the_boot(monkeypatch):
    made = _Singletons(start_fails=3, stop_fails=2)
    monkeypatch.setattr(_singleton, "importlib", made)

    services = AsyncExitStack()
    await lifespan._enter_services(builtin.server_parts(), services)
    started = [line.removeprefix("start ") for line in made.log]
    assert len(started) == _count_services()

    await services.aclose()
    assert made.log[len(started) :] == [f"stop {name}" for name in reversed(started)]


def test_a_drain_stops_the_servers_two_loops_then_the_packs():
    from src.server.app.setup import _builtin_parts, _pack_parts

    names = [name for name, _ in lifespan._drain_turn_starters((*_builtin_parts, *_pack_parts))]

    assert names == [
        "HookOutboxDrainer",
        "AutomationScheduler",
        *(name for part in _pack_parts for name, _ in part.turn_starters),
    ]


def _route_key(route) -> tuple:
    endpoint = getattr(route, "endpoint", None)
    return (
        getattr(endpoint, "__module__", None),
        getattr(endpoint, "__qualname__", None),
        route.path,
        frozenset(getattr(route, "methods", None) or ()),
    )


def test_every_route_the_app_serves_is_a_parts():
    from src.server.app.setup import _builtin_parts, _pack_parts, app

    declared = {
        _route_key(route)
        for part in (*_builtin_parts, *_pack_parts)
        if part.http is not None
        for router in part.http().routers
        for route in router.routes
    }
    # The schema and the docs pages are FastAPI's own.
    own = {app.openapi_url, app.docs_url, app.redoc_url, app.swagger_ui_oauth2_redirect_url}
    served = [route for route in app.routes if hasattr(route, "endpoint") and route.path not in own]

    assert served
    assert [r.path for r in served if _route_key(r) not in declared] == []


def _service(name: str, log: list[str], *, entry_raises: bool = False):
    @asynccontextmanager
    async def service():
        log.append(f"start {name}")
        if entry_raises:
            raise RuntimeError(f"{name} would not start")
        try:
            yield
        finally:
            log.append(f"stop {name}")

    return service


@pytest.mark.asyncio
async def test_a_start_that_fails_after_the_services_stops_them_before_the_pools(monkeypatch):
    log: list[str] = []
    monkeypatch.setattr(
        lifespan,
        "_builtin_parts",
        (
            ServerPart(services=(_service("a", log), _service("b", log))),
            ServerPart(services=(_service("c", log),)),
        ),
    )
    monkeypatch.setattr(
        lifespan,
        "_pack_parts",
        (ServerPart(services=(_service("d", log), _service("e", log, entry_raises=True))),),
    )

    @asynccontextmanager
    async def starts_until_a_pack_service_raises(app, builtin_services, pack_services):
        # The parts' services entered as the real start enters them: the
        # server's own, then the packs'.
        await lifespan._enter_services(lifespan._builtin_parts, builtin_services)
        await lifespan._enter_services(lifespan._pack_parts, pack_services)
        yield

    async def close_pools() -> None:
        log.append("pools closed")

    monkeypatch.setattr(lifespan, "_lifespan", starts_until_a_pack_service_raises)
    monkeypatch.setattr(lifespan, "_close_db_pools", close_pools)
    monkeypatch.delenv("LANGALPHA_STARTUP_REFUSALS", raising=False)

    with pytest.raises(RuntimeError, match="e would not start"):
        async with lifespan.lifespan(SimpleNamespace()):
            pytest.fail("the server served")

    assert log == [
        *(f"start {name}" for name in "abcde"),
        *(f"stop {name}" for name in "dcba"),
        "pools closed",
    ]


def _clashing(monkeypatch, own: ServerPart, pack: ServerPart, *, runs: bool) -> None:
    """One of the server's own parts and a pack on disk, set in place rather
    than deployed, since a deployment installs the agent runtime, which
    refuses the clash."""
    harbour = Pack(name="harbour", server=pack)
    monkeypatch.setattr(builtin, "BUILTIN", (Pack(name="server.tides", server=own),))
    monkeypatch.setattr(packs, "available_packs", lambda: {"harbour": harbour})
    monkeypatch.setattr(packs, "load_packs", lambda: (harbour,) if runs else ())


@pytest.mark.parametrize("runs", [True, False])
@pytest.mark.parametrize(
    ("field", "what"),
    [
        ("wakeup_kinds", "wakeup kind"),
        ("automation_triggers", "automation trigger type"),
        ("private_artifact_keys", "private artifact key"),
        ("chat_context_keys", "chat context key"),
    ],
)
def test_a_name_one_of_the_servers_parts_and_a_pack_both_declare_is_refused(
    monkeypatch, alone, field, what, runs
):
    # ``alone`` puts back the session's parts should anything be installed.
    _clashing(
        monkeypatch,
        ServerPart(**{field: ("tide",)}),
        ServerPart(**{field: ("tide",)}),
        runs=runs,
    )

    refused = f"the part 'server.tides' and the pack 'harbour' both declare the {what} 'tide'"
    with pytest.raises(PackError, match=refused):
        builtin.check_clashes()
    # Where a process that builds agents puts its parts together.
    with pytest.raises(PackError, match=refused):
        install_agent_runtime()


@pytest.mark.parametrize("runs", [True, False])
def test_one_of_the_servers_parts_and_a_pack_on_disk_taking_one_outbox_kind_are_refused(
    monkeypatch, runs
):
    _clashing(
        monkeypatch,
        ServerPart(command_outbox=lambda: {"tide": object()}),
        ServerPart(command_outbox=lambda: {"tide": object()}),
        runs=runs,
    )

    with pytest.raises(
        PackError,
        match="the part 'server.tides' and the pack 'harbour' both take the command outbox kind 'tide'",
    ):
        builtin.check_clashes()


def test_the_servers_own_parts_and_the_packs_on_disk_clash_nowhere():
    builtin.check_clashes()
    assert packs.owner_words("one", "two") == "the packs 'one' and 'two'"
    assert packs.owner_words("server.runs") == "the part 'server.runs'"


def test_a_field_reads_the_servers_own_parts_before_the_packs(deploy, monkeypatch):
    def keys(of: str):
        return lambda thread_id: (f"{of}:{thread_id}",)

    monkeypatch.setattr(
        builtin,
        "BUILTIN",
        (
            Pack(name="server.tides", server=ServerPart(thread_cache_keys=keys("tides"))),
            Pack(name="server.quiet", server=ServerPart()),
        ),
    )
    deploy(
        "harbour",
        on_disk=[
            Pack(name="harbour", server=ServerPart(thread_cache_keys=keys("harbour"))),
            Pack(name="moored", server=ServerPart(thread_cache_keys=keys("moored"))),
        ],
    )

    found = packs.declared("thread_cache_keys")
    assert [name for name, _ in found.running] == ["server.tides", "harbour"]
    assert [name for name, _ in found.absent] == ["moored"]
    assert packs.thread_cache_keys("t") == ("tides:t", "harbour:t")


def test_an_automation_type_of_the_servers_own_is_worded_by_its_part(deploy, monkeypatch):
    monkeypatch.setattr(
        builtin,
        "BUILTIN",
        (
            Pack(
                name="server.tides",
                server=ServerPart(
                    automation_triggers=("tide",),
                    automation_text=lambda kind, config: f"{kind} at {config['at']}",
                    automation_saved=lambda _, config: {**config, "zone": "UTC"},
                    automation_shown=lambda _, config: {"at": config["at"]},
                ),
            ),
        ),
    )
    deploy(on_disk=[])

    assert packs.automation_text("tide", {"at": 6}) == "tide at 6"
    assert packs.automation_text("cron", {}) is None
    assert packs.automation_saved("tide", {"at": 6}) == {"at": 6, "zone": "UTC"}
    assert packs.automation_shown("tide", {"at": 6, "zone": "UTC"}) == {"at": 6}
    assert packs.automation_saved("cron", {"at": 6}) == packs.automation_shown("cron", {"at": 6}) == {"at": 6}


def test_a_pack_that_does_not_run_still_shows_its_stored_automations(deploy):
    deploy(on_disk=[Pack(name="moored", server=ServerPart(
        automation_triggers=("tide",),
        automation_saved=lambda _, config: {**config, "zone": "UTC"},
        automation_shown=lambda _, config: {"at": config["at"]},
    ))])

    assert packs.automation_shown("tide", packs.automation_saved("tide", {"at": 6})) == {"at": 6}


def test_a_singleton_service_imports_its_module_only_when_entered(monkeypatch):
    made = SimpleNamespace(import_module=lambda module: pytest.fail(module))
    monkeypatch.setattr(_singleton, "importlib", made)

    assert callable(_singleton.singleton("Sweeper", "nowhere.at.all"))
