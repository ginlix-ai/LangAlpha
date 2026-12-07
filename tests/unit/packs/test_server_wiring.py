"""How the server runs what its packs add, shown with packs made up here."""

from __future__ import annotations

from contextlib import AsyncExitStack, asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest

from src.packs import Pack, ServerPart
from src.server.app import lifespan
from src.server.builtin import server_parts
from src.server.services.runs import restart_drain


def _service(name: str, log: list[str], *, stop_raises: bool = False):
    @asynccontextmanager
    async def service():
        log.append(f"start {name}")
        try:
            yield
        finally:
            log.append(f"stop {name}")
            if stop_raises:
                raise RuntimeError(f"{name} would not stop")

    return service


@pytest.mark.asyncio
async def test_services_start_in_order_and_stop_in_reverse():
    log: list[str] = []
    parts = (
        ServerPart(services=(_service("a", log), _service("b", log))),
        ServerPart(services=(_service("c", log),)),
    )

    services = AsyncExitStack()
    await lifespan._enter_services(parts, services)
    assert log == ["start a", "start b", "start c"]

    await services.aclose()
    assert log[3:] == ["stop c", "stop b", "stop a"]


@pytest.mark.asyncio
async def test_a_service_that_will_not_stop_does_not_keep_the_rest_running():
    log: list[str] = []
    parts = (
        ServerPart(
            services=(
                _service("a", log),
                _service("b", log, stop_raises=True),
                _service("c", log),
            )
        ),
    )

    services = AsyncExitStack()
    await lifespan._enter_services(parts, services)
    with pytest.raises(RuntimeError, match="b would not stop"):
        await services.aclose()

    assert log[3:] == ["stop c", "stop b", "stop a"]


def test_every_pack_registers_its_outbox_executors():
    calls: list[str] = []
    parts = (
        ServerPart(
            outbox_executors=(lambda: calls.append("a"), lambda: calls.append("b"))
        ),
        ServerPart(),
        ServerPart(outbox_executors=(lambda: calls.append("c"),)),
    )

    lifespan._register_executors(parts)

    assert calls == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_a_drain_stops_each_packs_turn_starters_after_the_servers_own():
    stopped: list[str] = []

    def stop(name: str):
        async def stop_loop() -> None:
            stopped.append(name)

        return stop_loop

    async def stop_feeds() -> None:
        raise RuntimeError("already gone")

    parts = (
        ServerPart(turn_starters=(("Alerts", stop("alerts")), ("Feeds", stop_feeds))),
        ServerPart(),
        ServerPart(turn_starters=(("Digests", stop("digests")),)),
    )
    drainer, scheduler = AsyncMock(), AsyncMock()
    drainer.stop.side_effect = stop("drainer")
    scheduler.shutdown.side_effect = stop("scheduler")

    with (
        patch(
            "src.server.services.hook_outbox.HookOutboxDrainer.get_instance",
            return_value=drainer,
        ),
        patch(
            "src.server.services.automation_scheduler.AutomationScheduler.get_instance",
            return_value=scheduler,
        ),
    ):
        await restart_drain._stop_turn_starters(
            lifespan._drain_turn_starters((*server_parts(), *parts))
        )

    # One that fails to stop is logged, and the rest are still stopped.
    assert stopped == ["drainer", "scheduler", "alerts", "digests"]


def test_each_packs_turn_inputs_reach_its_agent_part_under_its_name():
    from src.packs import TurnIds, turn_inputs

    ids = TurnIds(
        user_id="u-1", workspace_id="ws-1", thread_id="t-1", run_id="r-1", turn_index=3
    )
    listed = (
        Pack(name="one", server=ServerPart(turn_inputs=lambda ids: ("one", ids))),
        Pack(name="two"),
        Pack(name="three", server=ServerPart()),
        Pack(name="four", server=ServerPart(turn_inputs=lambda ids: None)),
        Pack(name="five", server=ServerPart(turn_inputs=lambda ids: ids.turn_index)),
    )

    with patch("src.packs.load_packs", return_value=listed):
        assert turn_inputs(ids) == {"one": ("one", ids), "five": 3}
