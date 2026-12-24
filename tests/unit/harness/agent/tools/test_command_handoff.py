"""What a command hand-off does on a computer whose commands stay in the call
(``HandOff.background`` False, a shared workspace's): the wait it is given and
the workspace its job's outbox is published for.
"""

from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from harness.agent.middleware.runtime_context.turn import TURN_DEADLINE_KEY, TURN_TIME_LIMIT_KEY
from harness.agent.parts import OutboxPublished
from harness.agent.tools import command_handoff
from harness.agent.tools.command_handoff import (
    SHARED_COMPUTER_KEY,
    CommandCall,
    HandOff,
    _first_wait,
    main_wait,
    take_job_outbox,
)
from harness.core.sandbox.jobs.protocol import Outbox


def _hand_off(*, background: bool) -> HandOff:
    return HandOff(
        thread_id="6a7c8021-0000-4000-8000-000000000001",
        user_id="user-1",
        workspace_id="00000000-0000-4000-8000-00000000aaaa",
        wakeups=True,
        background=background,
    )


def _clocked(seconds_left: float) -> dict:
    return {
        "configurable": {
            TURN_DEADLINE_KEY: time.time() + seconds_left,
            TURN_TIME_LIMIT_KEY: seconds_left,
        }
    }


class TestFirstWait:
    def test_a_computer_that_hands_off_is_cut_for_the_hand_off_to_land(self):
        config = _clocked(250)
        wait, waits_on = _first_wait(config, _hand_off(background=True), 300, False)
        assert (wait, waits_on) == (pytest.approx(main_wait(300, config), abs=1), True)
        assert wait < 300

    def test_one_that_stays_in_the_call_waits_to_the_tools_stop_when_that_is_sooner(self):
        config = _clocked(120)
        wait, waits_on = _first_wait(config, _hand_off(background=False), 300, False)
        assert waits_on is True
        # Past the short cut a hand-off would have been given.
        assert main_wait(300, config) < wait < 120

    def test_it_waits_its_timeout_when_the_clock_leaves_room(self):
        wait, _ = _first_wait(_clocked(3600), _hand_off(background=False), 300, False)
        assert wait == 300

    def test_it_waits_its_timeout_with_no_clock(self):
        assert _first_wait({}, _hand_off(background=False), 300, False) == (300, True)
        assert _first_wait(None, _hand_off(background=False), 300, False) == (300, True)


class TestTakeJobOutbox:
    @staticmethod
    def _installed(monkeypatch) -> AsyncMock:
        take = AsyncMock(return_value=OutboxPublished(text="Taken."))
        monkeypatch.setattr(command_handoff, "job_outbox_takers", lambda: {"note": take})
        return take

    @staticmethod
    def _call(configurable: dict) -> CommandCall:
        return CommandCall(
            tool="Bash",
            command="run",
            description=None,
            config={"configurable": configurable},
            session=SimpleNamespace(),
        )

    @pytest.mark.asyncio
    async def test_a_job_on_a_shared_computer_publishes_for_no_workspace(self, monkeypatch):
        take = self._installed(monkeypatch)
        outbox = Outbox(('{"kind": "note"}',))
        published = await take_job_outbox(
            outbox, self._call({"workspace_id": "ws-1", SHARED_COMPUTER_KEY: True})
        )
        assert published.text == "Taken."
        assert take.await_args.args[1] is None

    @pytest.mark.asyncio
    async def test_any_other_job_publishes_for_the_turns_workspace(self, monkeypatch):
        take = self._installed(monkeypatch)
        await take_job_outbox(Outbox(('{"kind": "note"}',)), self._call({"workspace_id": "ws-1"}))
        assert take.await_args.args[1] == "ws-1"
