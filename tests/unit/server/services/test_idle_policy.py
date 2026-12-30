"""How long a computer stays up after each kind of use, which ones the idle
sweep never stops, and what each reader of that rule makes of a computer no
provider knows."""

from datetime import datetime, timedelta, timezone
from typing import get_args
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import (
    DaytonaV2Config,
    E2BConfig,
    IdleStays,
    IdleStopConfig,
    SandboxConfig,
)

from src.server.contracts.turn_kinds import RunOrigin
from src.server.services import workspace_files
from src.server.services.computer_usage.causes import computer_cause, current_cause
from src.server.services.data_token_sweep import keeps_running
from src.server.services.idle_policy import (
    idle_stop_at,
    spared_by_idle_sweep,
    stays_offered,
    use_now,
    use_of,
)

NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)


def _ago(minutes: float) -> datetime:
    return NOW - timedelta(minutes=minutes)


@pytest.mark.parametrize(
    ("stamps", "left_min"),
    [
        # A person's use keeps it longest, an automation's shortest.
        ({"attended_at": _ago(3), "last_activity_at": _ago(3)}, 17),
        ({"warmed_at": _ago(3), "last_activity_at": _ago(3)}, 7),
        ({"attended_at": _ago(600), "last_activity_at": _ago(3)}, 2),
        ({"last_activity_at": _ago(3)}, 2),
        # A use with a shorter stay takes nothing from an earlier longer one.
        ({"attended_at": _ago(4), "last_activity_at": _ago(1)}, 16),
        ({"warmed_at": _ago(4), "last_activity_at": _ago(1)}, 6),
        ({"attended_at": _ago(18), "warmed_at": _ago(1), "last_activity_at": _ago(1)}, 9),
        # Nothing ever stamped it: idle since its row last changed.
        ({"updated_at": _ago(5)}, 15),
        ({"updated_at": _ago(5).replace(tzinfo=None)}, 15),
    ],
)
def test_a_computer_waits_by_the_use_that_earns_it_longest(stamps, left_min):
    stays = IdleStays(unattended=300, warm=600, inactive=1200)
    assert idle_stop_at(stamps, stays) == NOW + timedelta(minutes=left_min)


def test_a_row_with_no_stamp_at_all_has_no_stop():
    assert idle_stop_at({}, IdleStopConfig().balanced) is None


def test_the_setting_offers_what_the_default_provider_can_keep():
    assert stays_offered(SandboxConfig()) == dict(IdleStopConfig())
    # On E2B's smaller plan a sandbox runs an hour at most, the lead included.
    hobby = SandboxConfig(provider="e2b", e2b=E2BConfig(max_timeout=3600))
    assert stays_offered(hobby)["ready"] == IdleStays(unattended=300, warm=600, inactive=3000)
    # Daytona's second platform renews a run's limit only once half is spent.
    v2 = SandboxConfig(provider="daytona_v2")
    assert stays_offered(v2) == dict(IdleStopConfig())
    short = SandboxConfig(provider="daytona_v2", daytona_v2=DaytonaV2Config(max_timeout=3600))
    assert stays_offered(short)["ready"] == IdleStays(unattended=300, warm=600, inactive=1200)


def test_a_server_that_stops_no_computer_offers_no_stays():
    sandbox = MagicMock(creatable_providers=MagicMock(return_value=("local", "ssh")))
    assert stays_offered(sandbox) is None


def test_who_a_turn_leaves_waiting_follows_its_origin():
    """Every origin is placed on purpose: a new one fails here until it is."""
    assert {o: use_of(o) for o in get_args(RunOrigin)} == {
        "turn": "person",
        "report": "person",
        "wakeup": "unattended",
        "market_target": "unattended",
        "automation": "unattended",
    }


def test_a_background_rebuild_is_not_a_persons_use():
    assert use_of("platform_secret") == "unattended"


def test_work_nothing_named_counts_as_a_persons():
    assert use_now() == "person"
    with computer_cause("warm", client=None):
        assert use_now() == "warm"
        # The innermost cause wins, as it does for the record of the start.
        with computer_cause("turn", client=None):
            assert use_now() == "person"


@pytest.mark.asyncio
@pytest.mark.parametrize(("reading", "use"), [(True, "warm"), (False, "person")])
async def test_browsing_files_is_a_warm_up_and_changing_them_is_a_persons_use(reading, use):
    """The app lists a workspace's files by itself as it opens, so a read that
    counted as a person's gave a workspace only looked at the longest stay."""
    seen = []

    async def acquire(*_args, **_kwargs):
        seen.append((current_cause().name, use_now()))
        return MagicMock()

    manager = MagicMock(get_session_for_workspace=acquire)
    with (
        patch.object(workspace_files.WorkspaceManager, "get_instance", return_value=manager),
        patch.object(workspace_files, "db_get_workspace", AsyncMock(return_value={"id": "w"})),
    ):
        await workspace_files.acquire_sandbox("w", "u", reading=reading)
    assert seen == [("files", use)]


@pytest.mark.parametrize(
    ("computer", "spared"),
    [
        ({"kind": "daytona", "is_always_on": True}, True),
        ({"kind": "ssh"}, True),
        ({"kind": "daytona"}, False),
        # Always-on is read before the kind, so one no provider knows is spared.
        ({"kind": "retired", "is_always_on": True}, True),
    ],
)
def test_the_sweep_spares_an_always_on_computer_and_a_machine_of_the_users_own(
    computer, spared
):
    assert spared_by_idle_sweep(computer) is spared


def test_a_kind_no_provider_knows_is_left_to_the_caller():
    with pytest.raises(ValueError):
        spared_by_idle_sweep({"kind": "retired"})


@pytest.mark.asyncio
async def test_the_data_token_sweep_writes_nothing_for_a_kind_no_provider_knows():
    with patch(
        "src.server.services.computer_manager.ComputerManager.get_instance",
        return_value=MagicMock(),
    ) as manager:
        assert await keeps_running({"kind": "retired", "computer_id": "c-1"}) is False
        assert await keeps_running({"kind": "ssh", "computer_id": "c-1"}) is True
    manager.assert_not_called()


@pytest.mark.asyncio
async def test_the_data_token_sweep_reads_the_reapers_window_for_any_other_computer():
    manager = MagicMock(_idle_window=MagicMock(return_value=None))
    runs = MagicMock(has_active_tasks_for_computer=AsyncMock(return_value=False))
    with (
        patch(
            "src.server.services.computer_manager.ComputerManager.get_instance",
            return_value=manager,
        ),
        patch(
            "src.server.services.runs.executor.LocalRunExecutor.get_instance",
            return_value=runs,
        ),
    ):
        assert await keeps_running({"kind": "daytona", "computer_id": "c-1"}) is False
    manager._idle_window.assert_called_once()
