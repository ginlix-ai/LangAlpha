"""How fast a worker's followers read by held reads: each computer at its
kind's tick, stretched past the worker's budget, in whole seconds."""

from __future__ import annotations

from contextlib import ExitStack
from types import SimpleNamespace

import pytest

from harness.config.core import SandboxConfig
from src.server import runtime
from src.server.services.job_progress import pace as pace_mod
from src.server.services.job_progress.pace import Pace, Pacer


def test_the_pacer_stretches_every_tick_past_the_budget():
    pacer = Pacer()
    pace = Pace(tick_s=1.0, budget=20.0)
    assert pacer.tick_for(pace) == 1
    with pacer.following():
        assert pacer.followers == 1
        assert pacer.tick_for(Pace(tick_s=2.0, budget=20.0)) == 2
    with ExitStack() as stack:
        for _ in range(41):
            stack.enter_context(pacer.following())
        # 41 followers on 20 a second: 2.05 s, so 3.
        assert pacer.tick_for(pace) == 3
    assert pacer.followers == 0
    assert pacer.tick_for(Pace(tick_s=2.5, budget=20.0)) == 3


def test_the_pace_of_a_kind_comes_from_its_settings(monkeypatch):
    monkeypatch.setattr(runtime, "agent_config", None)
    for kind in ("daytona", "e2b", "docker", "ssh", "local", "memory", None):
        assert Pace.of(kind) == Pace(1.0, 20.0, True)
    sandbox = SandboxConfig.model_validate(
        {"progress_exec_budget": 5, "ssh": {"progress_tick_s": 3, "progress_stream": False}}
    )
    monkeypatch.setattr(runtime, "agent_config", SimpleNamespace(sandbox=sandbox))
    assert Pace.of("ssh") == Pace(3.0, 5.0, False)
    assert Pace.of("docker") == Pace(1.0, 5.0, True)
    with pytest.raises(ValueError):
        SandboxConfig.model_validate({"docker": {"progress_tick_s": 0.5}})


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    c = _Clock()
    monkeypatch.setattr(pace_mod, "time", SimpleNamespace(monotonic=c.monotonic))
    monkeypatch.setattr(pace_mod, "asyncio", SimpleNamespace(sleep=c.sleep))
    return c


@pytest.mark.asyncio
async def test_every_exec_start_shares_one_budget(clock):
    # Two a second: opens and ticked reads draw on the same turns, so a
    # ticked read after two opens waits half a second, as a third open would.
    pacer = Pacer()
    budget = Pace(tick_s=1.0, budget=2.0)
    await pacer.open(budget)
    await pacer.open(budget)
    assert clock.slept == []
    await pacer.open(budget, ticked=True)
    assert clock.slept == [0.5]
    # Only the opens stretch the held reads' ticks.
    assert pacer.opens() == 2


@pytest.mark.asyncio
async def test_a_budget_under_one_a_second_spaces_its_starts(clock):
    pacer = Pacer()
    half = Pace(tick_s=1.0, budget=0.5)
    for _ in range(3):
        await pacer.open(half)
    # One at once, then one every two seconds.
    assert clock.slept == [2.0, 2.0]
