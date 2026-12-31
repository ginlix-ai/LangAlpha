"""Per-computer admission for sandbox code runs.

The contract under test is the one the multi-worker checklist asks for: the slot
is a Redis-only signal, so every way it can go wrong has to end in the code
running unbounded rather than in a stuck turn.
"""

import asyncio
import inspect
import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.tools import code_admission
from tests.unit.harness.agent.job_fakes import COMMAND_ID, invoked, outcome, tool_call
from harness.agent.tools.code_admission import (
    code_run_key,
    code_run_slot,
    code_slots_for_tier,
    queue_timeout_seconds,
    reap_horizon_seconds,
    code_run_tiers_of,
)
from harness.agent.tools.command_handoff import HANDOFF_WAIT_S
from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    E2BConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    ResourceTier,
    SandboxConfig,
    SecurityConfig,
)

E2B_TIERS = E2BConfig().resource_tiers


class _FakePipeline:
    """The four commands ``acquire_slot_member`` issues, queued then executed."""

    def __init__(self, redis):
        self._redis = redis
        self._ops = []

    def zremrangebyscore(self, key, lo, hi):
        self._ops.append(("zremrangebyscore", key, lo, hi))
        return self

    def zadd(self, key, mapping):
        self._ops.append(("zadd", key, mapping))
        return self

    def zcard(self, key):
        self._ops.append(("zcard", key))
        return self

    def expire(self, key, ttl, nx=False, gt=False):
        self._ops.append(("expire", key, ttl))
        return self

    def zcount(self, key, lo, hi):
        self._ops.append(("zcount", key, lo, hi))
        return self

    async def execute(self):
        results = []
        if self._ops[0][0] == "zcount":
            self._redis.looks += 1
            if self._redis.fail_looks:
                raise ConnectionError("redis dropped the read")
        else:
            self._redis.admissions += 1
        for op in self._ops:
            if op[0] == "zcount":
                # The holders past the exclusive bound, the only form a look asks.
                scores = self._redis.zsets.get(op[1], {}).values()
                results.append(sum(s > float(op[2].removeprefix("(")) for s in scores))
            elif op[0] == "zremrangebyscore":
                _, key, _lo, hi = op
                members = self._redis.zsets.setdefault(key, {})
                removed = [m for m, s in members.items() if s <= hi]
                for m in removed:
                    del members[m]
                results.append(len(removed))
            elif op[0] == "zadd":
                _, key, mapping = op
                self._redis.zsets.setdefault(key, {}).update(mapping)
                results.append(len(mapping))
            elif op[0] == "zcard":
                results.append(len(self._redis.zsets.get(op[1], {})))
            else:
                results.append(True)
        return results


class FakeRedis:
    def __init__(self, fail=False):
        self.zsets: dict[str, dict[str, float]] = {}
        self.fail = fail
        self.fail_looks = False
        self.admissions = 0
        self.looks = 0

    def pipeline(self, transaction=True):
        if self.fail:
            raise ConnectionError("redis is down")
        return _FakePipeline(self)

    async def zrem(self, key, member):
        return int(self.zsets.get(key, {}).pop(member, None) is not None)


class _FakeCache:
    def __init__(self, client, enabled=True):
        self.client = client
        self.enabled = enabled


@pytest.fixture
def redis(monkeypatch):
    client = FakeRedis()
    monkeypatch.setattr(
        "src.utils.cache.redis_cache.get_cache_client", lambda: _FakeCache(client)
    )
    # The once-per-process fail-open warning must not leak between tests.
    monkeypatch.setattr(code_admission, "_fail_open_logged", False)
    return client


def _holders(redis, computer_id="comp-1"):
    return redis.zsets.get(code_run_key(computer_id), {})


# ---------------------------------------------------------------------------
# Sizing
# ---------------------------------------------------------------------------

class TestSizing:
    def test_each_tier_gets_its_presets_vcpu_count(self):
        """Read off the size, not the name: Large is 2 vCPU now."""
        assert code_slots_for_tier("standard", E2B_TIERS) == 1
        assert code_slots_for_tier("performance", E2B_TIERS) == 2
        assert code_slots_for_tier("max", E2B_TIERS) == 2
        assert code_slots_for_tier("XLARGE", E2B_TIERS) == 4
        # A size of the owner's own is its own cpu count.
        assert code_slots_for_tier("c6-m8-d30", E2B_TIERS) == 6

    def test_an_unknown_tier_gets_the_most_restrictive_entry(self):
        """A tier this provider does not size is a row from another colour or a
        removed tier; over-serialising one machine is cheaper than
        over-subscribing it."""
        assert code_slots_for_tier(None, E2B_TIERS) == 1
        assert code_slots_for_tier("titanic", E2B_TIERS) == 1
        assert code_slots_for_tier("xlarge", DaytonaConfig().resource_tiers) == 1
        assert code_slots_for_tier("max", None) == 1

    @pytest.mark.parametrize(
        "cpus,gib,slots",
        [
            (2, 16, 2), (4, 15.6, 4), (16, 64, 4), (None, 16, 1),
            # One for every 2 GB, so heavy scripts do not run it out of memory.
            (8, 7.7, 4), (8, 3.8, 2), (4, 1.9, 1), (4, 0.5, 1), (4, None, 1),
        ],
    )
    def test_the_servers_own_machine_gets_its_cpus_up_to_four(
        self, monkeypatch, cpus, gib, slots
    ):
        def sysconf(name):
            if gib is None:
                raise ValueError("unrecognized configuration name")
            return 4096 if name == "SC_PAGE_SIZE" else int(gib * 2**30 / 4096)

        monkeypatch.setattr("os.cpu_count", lambda: cpus)
        monkeypatch.setattr("os.sysconf", sysconf)
        sandbox = SandboxConfig()
        assert code_slots_for_tier("standard", sandbox.local.code_run_tiers()) == slots
        # Nothing here has asked an SSH machine for its CPUs.
        assert code_slots_for_tier("standard", sandbox.ssh.code_run_tiers()) == 1
        # A request that spells the placeholder's size out still finds it.
        assert sandbox.local.tier_for(ResourceTier(cpu=1, memory=1, disk=1)) == "standard"

    def test_a_size_the_deployment_wrote_for_its_own_machine_stands(self, monkeypatch):
        monkeypatch.setattr("os.cpu_count", lambda: 8)
        written = {"standard": {"cpu": 2, "memory": 4, "disk": 1}}
        sandbox = SandboxConfig(local={"resource_tiers": written})
        assert code_slots_for_tier("standard", sandbox.local.code_run_tiers()) == 2

    def test_the_tiers_are_the_sessions_own_providers(self):
        def session(provider):
            return SimpleNamespace(
                config=CoreConfig(
                    sandbox=SandboxConfig(provider=provider),
                    security=SecurityConfig(),
                    mcp=MCPConfig(),
                    logging=LoggingConfig(),
                    filesystem=FilesystemConfig(),
                )
            )

        assert "xlarge" in code_run_tiers_of(session("e2b"))
        assert "xlarge" not in code_run_tiers_of(session("daytona"))
        assert code_run_tiers_of(SimpleNamespace()) is None

    def test_the_reap_horizon_outlasts_the_longest_legitimate_hold(self):
        # The call's whole wait, each launch's transport and two installs.
        assert reap_horizon_seconds() > HANDOFF_WAIT_S + 3 * 30 + 2 * 180

    def test_the_slot_is_sized_from_the_wait_not_an_unread_execution_limit(self):
        """No job reads ``security.max_execution_time``: a slot sized from an
        operator's 30 would be reaped while still held."""
        assert queue_timeout_seconds() > HANDOFF_WAIT_S
        assert "max_execution_time" not in inspect.signature(code_run_slot).parameters

    def test_the_reap_horizon_is_overridable_for_tests(self, monkeypatch):
        monkeypatch.setenv("CODE_RUN_SLOT_TTL", "7")
        assert reap_horizon_seconds() == 7


# ---------------------------------------------------------------------------
# Admission
# ---------------------------------------------------------------------------

class TestAdmission:
    @pytest.mark.asyncio
    async def test_a_run_holds_one_member_and_releases_it(self, redis):
        async with code_run_slot("comp-1", tier="standard") as slot_id:
            assert slot_id is not None
            assert list(_holders(redis)) == [slot_id]
        assert _holders(redis) == {}

    @pytest.mark.asyncio
    async def test_the_slot_is_released_when_the_body_raises(self, redis):
        with pytest.raises(RuntimeError):
            async with code_run_slot("comp-1", tier="standard"):
                raise RuntimeError("boom")
        assert _holders(redis) == {}

    @pytest.mark.asyncio
    async def test_a_second_run_waits_while_the_first_holds_the_only_slot(
        self, redis
    ):
        observed: list[int] = []
        released = asyncio.Event()

        async def first():
            async with code_run_slot("comp-1", tier="standard"):
                observed.append(len(_holders(redis)))
                await asyncio.sleep(0.2)
            released.set()

        async def second():
            await asyncio.sleep(0.02)
            assert not released.is_set()
            async with code_run_slot("comp-1", tier="standard") as slot_id:
                # The first run is out before the second is ever admitted.
                assert released.is_set()
                assert list(_holders(redis)) == [slot_id]
                observed.append(len(_holders(redis)))

        await asyncio.gather(first(), second())
        assert observed == [1, 1]
        assert _holders(redis) == {}

    @pytest.mark.asyncio
    async def test_a_freed_slot_is_taken_at_once_however_long_the_run_has_waited(
        self, redis
    ):
        """The wait between looks must not grow, or the longest-queued run is the
        last to notice a freed slot. While it waits it only reads: an admission
        that is refused counts itself, which can refuse another run too."""
        key = code_run_key("comp-1")
        redis.zsets[key] = {"someone-else": time.time()}
        admitted_at: list[float] = []

        async def queued():
            async with code_run_slot("comp-1", tier="standard"):
                admitted_at.append(time.monotonic())

        run = asyncio.create_task(queued())
        await asyncio.sleep(1.0)
        assert redis.admissions == 1 and 8 <= redis.looks <= 21
        redis.zsets[key].clear()
        freed_at = time.monotonic()
        await run
        assert admitted_at[0] - freed_at < 0.3
        assert redis.admissions == 2

    @pytest.mark.asyncio
    async def test_a_crowded_worker_looks_no_more_often_in_all(self, redis):
        """Every look is a round trip on the worker's event loop, so one serves
        all its queued runs, whichever computers they wait for. A freed slot
        goes to the run that has waited longest, and wakes no other."""
        keys = [code_run_key(f"comp-{c}") for c in range(5)]
        for key in keys:
            redis.zsets[key] = {"someone-else": time.time()}
        admitted: list[int] = []

        async def queued(i: int):
            async with code_run_slot(f"comp-{i % 5}", tier="standard"):
                admitted.append(i)
                await asyncio.sleep(60)

        runs = []
        for i in range(100):
            runs.append(asyncio.create_task(queued(i)))
            await asyncio.sleep(0)
        await asyncio.sleep(1.0)
        assert 8 <= redis.looks <= 21 and redis.admissions == 100
        redis.zsets[keys[3]].clear()
        await asyncio.sleep(0.3)
        assert admitted == [3] and redis.admissions == 101
        for run in runs:
            run.cancel()
        await asyncio.gather(*runs, return_exceptions=True)
        assert code_admission._queued == []
        # Nothing queued, so nothing looks.
        await asyncio.wait_for(code_admission._looker, 1)

    @pytest.mark.asyncio
    async def test_a_performance_machine_admits_two_at_once(self, redis):
        entered = asyncio.Event()

        async def run(hold: float):
            async with code_run_slot(
                "comp-1", tier="performance", resource_tiers=E2B_TIERS
            ):
                entered.set()
                await asyncio.sleep(hold)
                return len(_holders(redis))

        counts = await asyncio.gather(run(0.1), run(0.1))
        assert entered.is_set()
        assert max(counts) == 2

    @pytest.mark.asyncio
    async def test_a_leaked_member_is_reaped_by_the_horizon(self, redis, monkeypatch):
        """A worker that died mid-run leaves its member behind; the next
        admission past the horizon reaps it rather than blocking forever."""
        monkeypatch.setenv("CODE_RUN_SLOT_TTL", "5")
        redis.zsets[code_run_key("comp-1")] = {"dead-worker": time.time() - 60}

        async with code_run_slot("comp-1", tier="standard") as slot_id:
            assert slot_id is not None
            assert list(_holders(redis)) == [slot_id]


# ---------------------------------------------------------------------------
# Fail-open
# ---------------------------------------------------------------------------

class TestFailOpen:
    @pytest.mark.asyncio
    async def test_no_computer_never_touches_redis(self, redis):
        async with code_run_slot(None, tier="standard") as slot_id:
            assert slot_id is None
        assert redis.zsets == {}

    @pytest.mark.asyncio
    async def test_a_disabled_cache_runs_unbounded(self, monkeypatch):
        monkeypatch.setattr(code_admission, "_fail_open_logged", False)
        monkeypatch.setattr(
            "src.utils.cache.redis_cache.get_cache_client",
            lambda: _FakeCache(FakeRedis(), enabled=False),
        )
        async with code_run_slot("comp-1", tier="standard") as slot_id:
            assert slot_id is None

    @pytest.mark.asyncio
    async def test_a_redis_error_runs_unbounded(self, monkeypatch):
        monkeypatch.setattr(code_admission, "_fail_open_logged", False)
        monkeypatch.setattr(
            "src.utils.cache.redis_cache.get_cache_client",
            lambda: _FakeCache(FakeRedis(fail=True)),
        )
        async with code_run_slot("comp-1", tier="standard") as slot_id:
            assert slot_id is None

    @pytest.mark.asyncio
    async def test_the_fail_open_warning_is_logged_once_per_process(
        self, monkeypatch
    ):
        monkeypatch.setattr(code_admission, "_fail_open_logged", False)
        monkeypatch.setattr(
            "src.utils.cache.redis_cache.get_cache_client",
            lambda: _FakeCache(FakeRedis(fail=True)),
        )
        warnings = []
        monkeypatch.setattr(
            code_admission.logger, "warning", lambda *a, **k: warnings.append(a)
        )
        for _ in range(3):
            async with code_run_slot("comp-1", tier="standard"):
                pass
        assert len(warnings) == 1

    @pytest.mark.asyncio
    async def test_a_queue_wait_that_expires_runs_unbounded_rather_than_failing(
        self, redis, monkeypatch
    ):
        monkeypatch.setenv("CODE_RUN_QUEUE_TIMEOUT", "0")
        redis.zsets[code_run_key("comp-1")] = {"someone-else": time.time()}

        async with code_run_slot("comp-1", tier="standard") as slot_id:
            assert slot_id is None
        # The other holder's member is untouched: a fail-open run holds nothing
        # and so can never release a slot it did not take.
        assert list(_holders(redis)) == ["someone-else"]

    @pytest.mark.asyncio
    async def test_redis_lost_while_queued_runs_unbounded(self, redis, monkeypatch):
        monkeypatch.setattr(code_admission, "_LOOKS_LOST_S", 0.2)
        redis.zsets[code_run_key("comp-1")] = {"someone-else": time.time()}

        async def queued():
            async with code_run_slot("comp-1", tier="standard") as slot_id:
                return slot_id

        run = asyncio.create_task(queued())
        await asyncio.sleep(0.05)
        redis.fail_looks = True
        assert await asyncio.wait_for(run, 1) is None

    @pytest.mark.asyncio
    async def test_a_short_loss_of_redis_does_not_start_the_queued_runs(self, redis):
        """Looks come so often that every queued run meets a restart."""
        key = code_run_key("comp-1")
        redis.zsets[key] = {"someone-else": time.time()}

        async def queued():
            async with code_run_slot("comp-1", tier="standard") as slot_id:
                return slot_id

        run = asyncio.create_task(queued())
        await asyncio.sleep(0.05)
        redis.fail_looks = True
        await asyncio.sleep(0.4)
        assert not run.done()
        redis.fail_looks = False
        redis.zsets[key].clear()
        assert await asyncio.wait_for(run, 1) is not None

    @pytest.mark.asyncio
    async def test_a_release_failure_does_not_break_the_run(
        self, redis, monkeypatch
    ):
        async with code_run_slot("comp-1", tier="standard"):
            async def boom(*_a, **_k):
                raise ConnectionError("redis went away mid-run")

            monkeypatch.setattr(redis, "zrem", boom)


# ---------------------------------------------------------------------------
# The tool
# ---------------------------------------------------------------------------

class TestExecuteCodeTool:
    """``ExecuteCode`` is where the bound actually binds."""

    @staticmethod
    def _backend(redis, seen: list, result) -> Any:
        class _Backend:
            livefs = None
            provider = "docker"
            channel = "docker"
            sandbox = SimpleNamespace(call_filer=None)

            async def settled_livefs(self, workspace_id=None):
                return None

            async def config_folder(self):
                return None

            async def start_code_job(self, code, *, wait_s, **_):
                seen.append(dict(_holders(redis)))
                return result

        return _Backend()

    @pytest.mark.asyncio
    async def test_full_upgrade_artifact_names_the_machine_that_ran_the_code(self, redis):
        from dataclasses import replace
        from harness.agent.tools.code_execution import create_execute_code_tool

        failed = replace(outcome(exit_code=1), full_import="pandas")
        tool = create_execute_code_tool(
            self._backend(redis, [], failed), None,
            session=SimpleNamespace(computer_id="comp-1", resource_tier="standard"),
        )
        reply = await tool.ainvoke(tool_call(tool.name, code="import pandas"))
        assert reply.artifact["runtime_upgrade"] == {"computer_id": "comp-1", "module": "pandas"}

    @pytest.mark.asyncio
    async def test_a_session_bound_run_holds_a_slot_for_its_machine(self, redis):
        from harness.agent.tools.code_execution import create_execute_code_tool

        seen: list = []
        session = SimpleNamespace(computer_id="comp-1", resource_tier="standard")
        tool = create_execute_code_tool(
            self._backend(redis, seen, outcome(output="ok")), None, session=session
        )

        out = await invoked(tool, code="print(1)")

        assert out.startswith("SUCCESS")
        assert len(seen) == 1 and len(seen[0]) == 1
        assert _holders(redis) == {}

    @pytest.mark.asyncio
    async def test_a_run_handed_off_lets_its_slot_go(self, redis):
        """One long run must not hold every other on the computer for an hour."""
        from harness.agent.tools.code_execution import create_execute_code_tool
        from harness.agent.tools.command_handoff import HandOff

        seen: list = []
        session = SimpleNamespace(computer_id="comp-1", resource_tier="standard")
        hand_off = HandOff(
            thread_id="00000000-0000-4000-8000-000000000001",
            user_id="user-1",
            workspace_id="00000000-0000-4000-8000-00000000aaaa",
            wakeups=True,
        )
        tool = create_execute_code_tool(
            self._backend(redis, seen, outcome(done=False, duration_s=300)),
            None,
            session=session,
            hand_off=hand_off,
        )

        with patch(
            "src.server.database.runs.command_runs.record_handoff", new=AsyncMock()
        ):
            msg = await tool.ainvoke(tool_call("ExecuteCode", code="run()"))

        assert len(seen) == 1 and len(seen[0]) == 1
        assert _holders(redis) == {}
        assert COMMAND_ID in msg.content

    @pytest.mark.asyncio
    async def test_a_run_with_no_session_skips_admission(self, redis):
        from harness.agent.tools.code_execution import create_execute_code_tool

        seen: list = []
        backend = self._backend(redis, seen, outcome(output="ok"))
        tool = create_execute_code_tool(backend, None)
        out = await invoked(tool, code="print(1)")

        assert out.startswith("SUCCESS")
        assert redis.zsets == {}
