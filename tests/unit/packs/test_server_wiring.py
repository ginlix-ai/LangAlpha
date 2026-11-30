"""How the server runs what its packs add, shown with packs made up here."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest

from src.packs import Pack, ServerPart
from src.server.app import setup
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

    services = await setup._enter_pack_services(parts)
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

    services = await setup._enter_pack_services(parts)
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

    setup._register_pack_executors(parts)

    assert calls == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_a_drain_stops_each_packs_turn_starters_with_the_servers_own():
    stopped: list[str] = []

    async def stop_alerts() -> None:
        stopped.append("alerts")

    async def stop_feeds() -> None:
        raise RuntimeError("already gone")

    async def stop_digests() -> None:
        stopped.append("digests")

    listed = (
        Pack(
            name="one",
            server=ServerPart(
                turn_starters=(("Alerts", stop_alerts), ("Feeds", stop_feeds))
            ),
        ),
        Pack(name="two"),
        Pack(
            name="three", server=ServerPart(turn_starters=(("Digests", stop_digests),))
        ),
    )
    drainer, scheduler = AsyncMock(), AsyncMock()

    with (
        patch("src.packs.load_packs", return_value=listed),
        patch(
            "src.server.services.hook_outbox.HookOutboxDrainer.get_instance",
            return_value=drainer,
        ),
        patch(
            "src.server.services.automation_scheduler.AutomationScheduler.get_instance",
            return_value=scheduler,
        ),
    ):
        await restart_drain._stop_turn_starters()

    drainer.stop.assert_awaited_once()
    scheduler.shutdown.assert_awaited_once()
    # One that fails to stop is logged, and the rest are still stopped.
    assert stopped == ["alerts", "digests"]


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
