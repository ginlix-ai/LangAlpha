"""A start refused while the sandbox's host recovers is waited on, never deleted.

The refusal is a 503 that only its wording tells apart from any other
overload, so detection is pinned on the exception the SDK really raises. Past
the policy's threshold the sandbox is called gone, which makes the start
rebuild from the backup; the sandbox itself may come back with files the
backup lacks, so nothing on that path may delete it.
"""

import asyncio
import contextlib
import json
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from daytona.v0._utils.errors import intercept_errors
from daytona.v0.common.errors import DaytonaServiceUnavailableError
from daytona_api_client_async.exceptions import ServiceException

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.sandbox import start_report
from harness.core.sandbox.providers.daytona import DaytonaProvider
from harness.core.sandbox.providers.ssh import SSHProvider
from harness.core.sandbox.providers.ssh_runtime import SSHRuntime
from harness.core.sandbox.sandbox import Sandbox
from harness.core.sandbox.retry import RetryPolicy
from harness.core.sandbox.runtime import (
    HostUnavailablePolicy,
    RuntimeState,
    SandboxGoneError,
    SandboxHostLostError,
    SandboxHostUnavailableError,
    SandboxRuntime,
    SandboxTransientError,
)

HOST_RECOVERING = (
    "Sandbox start is temporarily unavailable while the sandbox's host "
    "recovers. Please retry in a few moments."
)
SANDBOX = "sb-host-1"
OUTAGE_SINCE = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)


async def _sdk_start_error(message: str, status: int = 503) -> Exception:
    """The exception ``AsyncSandbox.start`` raises for this HTTP answer."""

    @intercept_errors(message_prefix="Failed to start sandbox: ")
    async def start():
        raise ServiceException(
            status=status,
            reason="Service Unavailable",
            body=json.dumps(
                {"statusCode": status, "message": message, "error": "Service Unavailable"}
            ),
        )

    try:
        await start()
    except Exception as exc:
        return exc
    raise AssertionError("the SDK call did not fail")


def _daytona() -> DaytonaProvider:
    return DaytonaProvider.__new__(DaytonaProvider)


@pytest.mark.asyncio
async def test_the_host_recovery_refusal_is_detected_on_the_real_sdk_error():
    exc = await _sdk_start_error(HOST_RECOVERING)

    assert isinstance(exc, DaytonaServiceUnavailableError)
    assert str(exc) == f"Failed to start sandbox: {HOST_RECOVERING}"
    assert _daytona().is_host_unavailable(exc) is True


@pytest.mark.asyncio
async def test_another_503_is_not_a_host_outage():
    exc = await _sdk_start_error("Service temporarily unavailable, try again later")

    assert isinstance(exc, DaytonaServiceUnavailableError)
    assert _daytona().is_host_unavailable(exc) is False


@pytest.mark.asyncio
async def test_the_wording_without_a_503_is_not_a_host_outage():
    exc = await _sdk_start_error(HOST_RECOVERING, status=500)

    assert _daytona().is_host_unavailable(exc) is False


class _Runtime:
    def __init__(self, failure: Exception | None):
        self._failure = failure
        self.delete = AsyncMock()
        self.stop = AsyncMock()
        self.fetch_working_dir = AsyncMock(return_value="/home/workspace")

    says_config_home = False

    async def login_config_home(self):
        return ""

    async def get_state(self):
        return RuntimeState.STOPPED

    async def start(self, timeout):
        if self._failure is not None:
            raise self._failure


class _Provider(DaytonaProvider):
    """Daytona's own classifiers over a runtime that never reaches the network."""

    def __init__(self, runtime: _Runtime):
        self._runtime = runtime

    async def get(self, sandbox_id, **kwargs):
        return self._runtime

    async def prepare_reconnect(self, runtime, *, tier=None):
        pass

    async def close(self):
        pass


class _OwnMachine(_Provider):
    recreatable = SSHProvider.recreatable


def _policy(
    *,
    rebuild: bool = False,
    failure: Exception | None = None,
    current: bool | None = True,
):
    policy = AsyncMock(spec=HostUnavailablePolicy)
    policy.rebuild_now.return_value = OUTAGE_SINCE if rebuild else None
    policy.rebuild_now.side_effect = failure
    policy.reconnected.return_value = current
    return policy


def _sandbox(failure: Exception | None, policy=None) -> tuple[Sandbox, _Runtime]:
    config = CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )
    runtime = _Runtime(failure)
    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=_Provider(runtime),
    ):
        sandbox = Sandbox(config, None, host_unavailable_policy=policy)
    sandbox._start_internal_mcp_servers = AsyncMock(return_value=True)
    return sandbox, runtime


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy",
    [None, _policy(rebuild=False), _policy(failure=RuntimeError("db down"))],
    ids=["no-policy", "within-threshold", "policy-failed"],
)
async def test_until_the_policy_says_rebuild_the_outage_is_transient(policy):
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure, policy)

    with pytest.raises(SandboxHostUnavailableError) as raised:
        await sandbox.reconnect(SANDBOX)

    assert isinstance(raised.value, SandboxTransientError)
    assert not isinstance(raised.value, SandboxGoneError)
    # The person reads the provider's own words, as before.
    assert str(raised.value) == str(failure)
    assert raised.value.__cause__ is failure
    if policy is not None:
        policy.rebuild_now.assert_awaited_once_with(SANDBOX, None)
        policy.reconnected.assert_not_awaited()
    await sandbox.cleanup()
    runtime.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_rebuild_calls_the_sandbox_gone_and_never_deletes_it():
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure, _policy(rebuild=True))

    with pytest.raises(SandboxHostLostError) as raised:
        await sandbox.reconnect(SANDBOX)

    assert isinstance(raised.value, SandboxGoneError)
    assert raised.value.sandbox_id == SANDBOX
    # The rebuild binds only while this outage is still the row's.
    assert raised.value.outage_since == OUTAGE_SINCE
    # Kept even if a later reconnect on this handle were to complete.
    sandbox._reconnect_incomplete = False
    await sandbox.cleanup()
    runtime.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_another_start_failure_never_asks_the_policy():
    failure = await _sdk_start_error("Service temporarily unavailable, try again later")
    policy = _policy(rebuild=True)
    sandbox, _ = _sandbox(failure, policy)

    with pytest.raises(DaytonaServiceUnavailableError):
        await sandbox.reconnect(SANDBOX)

    policy.rebuild_now.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_sandbox_that_comes_up_ends_the_outage():
    """However it was reached: a reconnect that finds the row already running
    writes no status, so this is what stops a stale stamp from cutting the
    next outage short."""
    policy = _policy()
    sandbox, _ = _sandbox(None, policy)

    await sandbox.reconnect(SANDBOX)

    policy.reconnected.assert_awaited_once_with(SANDBOX)
    policy.rebuild_now.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("starts", [True, False])
@pytest.mark.parametrize("listener_fails", [True, False])
async def test_a_reconnect_says_a_sandbox_is_down_before_it_starts_it(starts, listener_fails):
    """The server ends the sandbox's run on it, and what it was last seen doing
    is overwritten once the start brings it back up."""
    failure = None if starts else await _sdk_start_error("no capacity")
    sandbox, runtime = _sandbox(failure)
    told, before = [], time.monotonic()

    async def note(what):
        told.append(what)
        if listener_fails:
            raise RuntimeError("listener")

    listener = SimpleNamespace(
        found_down=lambda sandbox_id, kind, asked_at: note(
            ("down", sandbox_id, kind, before <= asked_at <= time.monotonic())
        ),
        came_up=lambda report: note(("up", report.sandbox_id, report.started)),
    )
    start = runtime.start

    async def recorded_start(timeout):
        told.append("start")
        await start(timeout)

    runtime.start = recorded_start
    start_report.set_runtime_listener(listener)
    try:
        with contextlib.nullcontext() if starts else pytest.raises(type(failure)):
            await sandbox.reconnect(SANDBOX)
    finally:
        start_report.set_runtime_listener(None)

    down = [("down", SANDBOX, "daytona", True), "start"]
    assert told == (down + [("up", SANDBOX, True)] if starts else down)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "waiting,landed", [("stopping", "stopped"), ("archiving", "archived")]
)
async def test_a_sandbox_waited_out_is_down_as_of_the_read_that_found_it_so(waiting, landed):
    """Another caller can start it, and open a run, while the outage clock is
    being told; a later time would end that run too."""
    policy = _policy()
    sandbox, runtime = _sandbox(None, policy)
    runtime.get_state = AsyncMock(
        side_effect=[SimpleNamespace(value=waiting), SimpleNamespace(value=landed)]
    )
    noted, asked = {}, []

    async def observed(_sandbox_id, state):
        noted[state] = time.monotonic()

    async def found_down(_sandbox_id, _kind, asked_at):
        asked.append(asked_at)

    policy.observed.side_effect = observed
    start_report.set_runtime_listener(
        SimpleNamespace(found_down=found_down, came_up=AsyncMock())
    )
    try:
        await sandbox.reconnect(SANDBOX)
    finally:
        start_report.set_runtime_listener(None)

    [asked_at] = asked
    assert noted[waiting] < asked_at < noted[landed]


@pytest.mark.asyncio
async def test_the_outage_ends_before_any_later_setup_can_fail():
    """The sandbox is up once its start returns; a setup step failing after
    that must not leave the clock running for the next outage."""
    policy = _policy()
    sandbox, runtime = _sandbox(None, policy)
    runtime.fetch_working_dir.side_effect = SandboxTransientError("toolbox blip")

    with pytest.raises(SandboxTransientError):
        await sandbox.reconnect(SANDBOX)

    policy.reconnected.assert_awaited_once_with(SANDBOX)


@pytest.mark.asyncio
async def test_a_sandbox_a_rebuild_replaced_meanwhile_is_neither_used_nor_deleted():
    """Its host came back while a rebuild authorized by the outage ran, and
    that rebuild bound first: the machine is on the new sandbox now, and this
    one may hold files the backup lacks."""
    sandbox, runtime = _sandbox(None, _policy(current=False))

    with pytest.raises(SandboxGoneError) as raised:
        await sandbox.reconnect(SANDBOX)

    assert not isinstance(raised.value, SandboxHostLostError)
    runtime.fetch_working_dir.assert_not_awaited()
    sandbox._start_internal_mcp_servers.assert_not_awaited()
    # Started for nothing: stopped, so it neither runs unowned nor loses its disk.
    runtime.stop.assert_awaited_once()
    sandbox._reconnect_incomplete = False
    await sandbox.cleanup()
    runtime.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_sandbox_the_machine_has_not_named_yet_stays_in_use():
    """A sandbox being built to replace another reconnects on a transient
    during its own setup, before its bind."""
    sandbox, runtime = _sandbox(None, _policy(current=None))

    await sandbox.reconnect(SANDBOX)

    runtime.fetch_working_dir.assert_awaited_once()
    runtime.stop.assert_not_awaited()
    await sandbox.cleanup()
    runtime.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_without_an_answer_from_the_machine_the_reconnect_is_retried():
    """Used on without it, the sandbox could be one a rebuild is about to replace."""
    failure = RuntimeError("db down")
    policy = _policy()
    policy.reconnected.side_effect = failure
    sandbox, runtime = _sandbox(None, policy)

    with pytest.raises(SandboxTransientError) as raised:
        await sandbox.reconnect(SANDBOX)

    assert raised.value.__cause__ is failure
    runtime.fetch_working_dir.assert_not_awaited()
    await sandbox.cleanup()
    runtime.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_sandbox_lost_mid_turn_fails_its_handle_until_it_reconnects():
    """A ready handle that kept answering ready would be reused by every turn
    on this worker, and the rebuild would never run here."""
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure, _policy(rebuild=True))
    sandbox.sandbox_id = SANDBOX
    sandbox.runtime = runtime

    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=_Provider(runtime),
    ):
        with pytest.raises(SandboxHostLostError) as raised:
            await sandbox._ensure_sandbox_connected()
        assert sandbox.is_ready() is False
        assert sandbox.has_failed() is True
        assert sandbox.init_error is raised.value

        runtime._failure = None
        await sandbox._ensure_sandbox_connected()

    assert sandbox.is_ready() is True
    assert sandbox.has_failed() is False


@pytest.mark.asyncio
async def test_a_sandbox_still_the_machines_after_its_host_came_back_is_deleted_with_it():
    """A rebuild authorized on this handle that never bound leaves the sandbox
    the machine's; the handle reconnecting must not keep it from teardown."""
    failure = await _sdk_start_error(HOST_RECOVERING)
    policy = _policy(rebuild=True)
    sandbox, runtime = _sandbox(failure, policy)
    with pytest.raises(SandboxHostLostError):
        await sandbox.reconnect(SANDBOX)

    runtime._failure = None
    await sandbox.reconnect(SANDBOX)
    await sandbox.cleanup()

    runtime.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_replaced_sandbox_is_stopped_through_a_transport_blip():
    """No row names it any more, so this stop is the only one it gets."""
    sandbox, runtime = _sandbox(None, _policy(current=False))
    runtime.stop = AsyncMock(side_effect=[ConnectionResetError("reset"), None])

    with pytest.raises(SandboxGoneError):
        await sandbox.reconnect(SANDBOX)

    assert runtime.stop.await_count == 2


@pytest.mark.asyncio
async def test_a_transient_start_inside_a_reconnect_retries_the_start():
    """Reconnecting again from inside the reconnect waited on its own lock."""
    sandbox, runtime = _sandbox(None)
    sandbox.sandbox_id = SANDBOX
    sandbox.runtime = runtime
    runtime.start = AsyncMock(side_effect=[ConnectionResetError("reset"), None])

    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=_Provider(runtime),
    ):
        await asyncio.wait_for(sandbox._ensure_sandbox_connected(), timeout=10)

    assert runtime.start.await_count == 2
    assert sandbox.is_ready() is True


@pytest.mark.asyncio
async def test_a_sandbox_serving_again_after_its_outage_is_deleted_with_it():
    """A host back from an outage answers the next call on a new connection,
    with no reconnect to complete; kept, the removal left it running."""
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure)
    with pytest.raises(SandboxHostUnavailableError):
        await sandbox.reconnect(SANDBOX)

    await sandbox._runtime_call(
        AsyncMock(return_value="ok"), retry_policy=RetryPolicy.SAFE
    )
    await sandbox.cleanup()

    runtime.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_read_that_never_reaches_the_machine_is_no_sign_of_it_serving_again():
    """Only an SSH machine keeps a config home; elsewhere the read answers
    without a call, so a command's guard reading it keeps the sandbox."""
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure)
    with pytest.raises(SandboxHostUnavailableError):
        await sandbox.reconnect(SANDBOX)

    assert await sandbox.login_config_home() == ""
    await sandbox.cleanup()

    runtime.delete.assert_not_awaited()
    assert SSHRuntime.says_config_home and not SandboxRuntime.says_config_home


@pytest.mark.asyncio
async def test_a_removal_deletes_a_sandbox_no_reconnect_completed_on():
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure)
    with pytest.raises(SandboxHostUnavailableError):
        await sandbox.reconnect(SANDBOX)

    sandbox.release_for_removal()
    await sandbox.cleanup()

    runtime.delete.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("removed", [True, False])
async def test_a_computer_on_its_owners_machine_goes_only_with_its_removal(removed):
    """A start that failed or lost its claim cleans up its session, and by
    then the computer's folder, under the same id, may be the next start's."""
    sandbox, runtime = _sandbox(None)
    sandbox.computer_id = "3f2b8c1e-0d4a-4e55-9a70-1c2d3e4f5a6b"
    sandbox.runtime = runtime
    sandbox.provider.__class__ = _OwnMachine
    if removed:
        sandbox.release_for_removal()

    await sandbox.cleanup()

    assert runtime.delete.await_count == int(removed)


@pytest.mark.asyncio
async def test_a_removal_still_keeps_a_sandbox_left_for_salvage():
    failure = await _sdk_start_error(HOST_RECOVERING)
    sandbox, runtime = _sandbox(failure, _policy(rebuild=True))
    with pytest.raises(SandboxHostLostError):
        await sandbox.reconnect(SANDBOX)

    sandbox.release_for_removal()
    await sandbox.cleanup()

    runtime.delete.assert_not_awaited()


STATE_CHANGE = "Sandbox state change in progress"


@pytest.mark.asyncio
async def test_a_start_refused_mid_transition_is_detected_on_the_real_sdk_error():
    exc = await _sdk_start_error(STATE_CHANGE, status=409)

    assert _daytona().is_transition_in_progress(exc) is True
    assert _daytona().is_host_unavailable(exc) is False


def _ticking(step: float):
    """``time.monotonic`` that moves *step* seconds a read, so the waits'
    deadlines pass with ``asyncio.sleep`` patched out."""
    now = {"t": 0.0}

    def tick():
        now["t"] += step
        return now["t"]

    return tick


class _Booting(_Runtime):
    """Stopped when first read; the start is refused 409 while the provider
    boots it, and later reads walk through *after*."""

    def __init__(self, failure: Exception, after: list[RuntimeState]):
        super().__init__(failure)
        self._reads = iter([RuntimeState.STOPPED, *after])
        self._last = RuntimeState.STOPPED
        self.recover_from_error = AsyncMock()

    async def get_state(self):
        self._last = next(self._reads, self._last)
        return self._last


@pytest.mark.asyncio
async def test_a_start_refused_mid_transition_waits_for_the_boot_to_land():
    """Prod 2026-12-03..06: seven turns, each an automation's or a wakeup's
    first start of a stopped Daytona sandbox, failed on this 409 while the
    boot it named went on to finish."""
    failure = await _sdk_start_error(STATE_CHANGE, status=409)
    sandbox, runtime = _sandbox(None)
    booting = _Booting(failure, [RuntimeState.STARTING, RuntimeState.STARTING, RuntimeState.RUNNING])
    sandbox.provider._runtime = booting

    with patch("asyncio.sleep", new=AsyncMock()):
        await sandbox.reconnect(SANDBOX)

    booting.fetch_working_dir.assert_awaited_once()
    booting.recover_from_error.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refused_start_whose_boot_errors_is_a_retry_at_once():
    """Daytona abandons a container start after 120 s and leaves the sandbox in
    error: the wait ends at that sighting, the next open recovers it, and the
    refusal stays the error's cause for the logs."""
    failure = await _sdk_start_error(STATE_CHANGE, status=409)
    sandbox, _ = _sandbox(None)
    booting = _Booting(failure, [RuntimeState.STARTING, RuntimeState.ERROR])
    sandbox.provider._runtime = booting
    sleep = AsyncMock()

    with (
        patch("asyncio.sleep", new=sleep),
        pytest.raises(SandboxTransientError, match="did not finish starting") as raised,
    ):
        await sandbox.reconnect(SANDBOX)

    assert "state 'error'" in str(raised.value)
    assert raised.value.__cause__ is failure
    assert sleep.await_count == 2
    booting.recover_from_error.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refused_start_left_stopped_is_a_retry_once_the_wait_ends():
    """No boot under way after all: never started again from here, where a
    start mid-archive would error the sandbox beyond recovery."""
    failure = await _sdk_start_error(STATE_CHANGE, status=409)
    sandbox, _ = _sandbox(None)
    sandbox.provider._runtime = _Booting(failure, [RuntimeState.STOPPED])

    with (
        patch("asyncio.sleep", new=AsyncMock()),
        patch("harness.core.sandbox.reconnect.time.monotonic", _ticking(5.0)),
        pytest.raises(SandboxTransientError, match="state 'stopped'") as raised,
    ):
        await sandbox.reconnect(SANDBOX)

    assert raised.value.__cause__ is failure


@pytest.mark.asyncio
async def test_a_refused_start_still_booting_at_the_deadline_keeps_its_refusal():
    """Stuck in starting goes through the outage clock, which waits; the 409
    stays the cause the logs show."""
    failure = await _sdk_start_error(STATE_CHANGE, status=409)
    sandbox, _ = _sandbox(None, _policy())
    sandbox.provider._runtime = _Booting(failure, [RuntimeState.STARTING])

    with (
        patch("asyncio.sleep", new=AsyncMock()),
        patch("harness.core.sandbox.reconnect.time.monotonic", _ticking(5.0)),
        pytest.raises(SandboxTransientError, match="state 'starting'") as raised,
    ):
        await sandbox.reconnect(SANDBOX)

    assert raised.value.__cause__ is failure


@pytest.mark.asyncio
async def test_a_boot_found_starting_that_errors_ends_the_wait_at_once():
    sandbox, _ = _sandbox(None)
    found = _Booting(None, [RuntimeState.ERROR])
    found._reads = iter([RuntimeState.STARTING, RuntimeState.ERROR])
    sandbox.provider._runtime = found
    sleep = AsyncMock()

    with (
        patch("asyncio.sleep", new=sleep),
        pytest.raises(SandboxTransientError, match="state 'error'"),
    ):
        await sandbox.reconnect(SANDBOX)

    assert sleep.await_count == 1


@pytest.mark.asyncio
async def test_a_boot_still_under_way_at_the_deadline_is_a_retry():
    """Still starting at the end of the wait is a sandbox that exists: the
    retry card, never a replacement."""
    failure = await _sdk_start_error(STATE_CHANGE, status=409)
    sandbox, _ = _sandbox(None)
    sandbox.provider._runtime = _Booting(failure, [RuntimeState.STARTING])

    with (
        patch("asyncio.sleep", new=AsyncMock()),
        patch("harness.core.sandbox.reconnect.time.monotonic", _ticking(5.0)),
        pytest.raises(SandboxTransientError, match="did not finish starting") as raised,
    ):
        await sandbox.reconnect(SANDBOX)

    assert "state 'starting'" in str(raised.value)
    assert not isinstance(raised.value, SandboxGoneError)


@pytest.mark.parametrize(
    "raw", ["creating", "pulling_snapshot", "pending_build", "building_snapshot", "resuming"]
)
def test_a_boot_step_on_a_cold_runner_reads_as_starting(raw):
    """Read as error, a start went into a boot already under way and drew the
    409 on every open until the boot ended. The usage ledger reads them as
    before, deciding nothing."""
    from harness.core.sandbox.providers.daytona import _ALLOCATION_STATES
    from harness.core.sandbox.providers.daytona_runtime import _RUNTIME_STATES

    assert _RUNTIME_STATES[raw] is RuntimeState.STARTING
    assert _ALLOCATION_STATES.get(raw) is None


@pytest.mark.asyncio
async def test_a_read_that_hangs_ends_the_wait_near_its_deadline():
    """Each read gets what is left of the wait, so a provider read that hangs
    cannot hold a boot wait past its deadline by the read's own budget."""
    import asyncio
    import time

    from harness.core.sandbox import reconnect

    async def hangs(*_args):
        await asyncio.Event().wait()

    began = time.monotonic()
    with (
        patch.object(reconnect, "_read_state", hangs),
        patch.object(reconnect, "_LAST_READ_S", 0.05),
        pytest.raises(SandboxTransientError, match="did not answer a state read"),
    ):
        await reconnect._wait_out(
            None, SANDBOX, "starting", until=lambda s: s == "running", for_s=0.1
        )

    assert time.monotonic() - began < 1.0


@pytest.mark.asyncio
async def test_a_read_cut_at_the_deadline_never_reads_as_stuck():
    """The sandbox may have reached running while the read hung, so the state
    before it is no sighting: an outage clock already past its threshold must
    not be asked to rebuild a computer that may be running."""
    from harness.core.sandbox import reconnect

    async def hangs(*_args):
        await asyncio.Event().wait()

    policy = _policy(rebuild=True)
    sandbox, _ = _sandbox(None, policy)
    with (
        patch.object(reconnect, "_read_state", hangs),
        patch.object(reconnect, "_LAST_READ_S", 0.05),
        patch.object(reconnect, "_START_WAIT_S", 0.1),
        pytest.raises(SandboxTransientError, match="did not answer a state read"),
    ):
        await reconnect._await_boot(sandbox, SANDBOX, "starting")

    policy.rebuild_now.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_slow_note_of_a_move_is_not_cut_by_the_reads_budget():
    """A move read inside the budget is told to the outage clock however long
    that takes: cut there, the wait would end on the state before the move,
    which the clock may still hold, and read the sandbox as stuck in it."""
    import asyncio

    from harness.core.sandbox import reconnect

    noted = []

    async def reads_running(*_args):
        return "running"

    async def slow_note(_sandbox, _sandbox_id, state):
        await asyncio.sleep(0.3)
        noted.append(state)

    with (
        patch.object(reconnect, "_read_state", reads_running),
        patch.object(reconnect, "_note_state", slow_note),
        patch.object(reconnect, "_LAST_READ_S", 0.05),
    ):
        state, _ = await reconnect._wait_out(
            None, SANDBOX, "starting", until=lambda s: s == "running", for_s=0.1
        )

    assert state == "running"
    assert noted == ["running"]
