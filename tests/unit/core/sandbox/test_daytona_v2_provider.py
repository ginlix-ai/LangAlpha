"""Contracts of the ``daytona_v2`` provider that the rest of the system leans on.

Daytona's second platform pauses instead of stopping, reads a moment behind
its own transitions, sizes by physical core and hands every sandbox its own
secret placeholder; each test here pins the translation that keeps one of
those from leaking.
"""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from daytona.v2.errors import (
    AuthenticationError,
    ConflictError,
    DaytonaError,
    NotFoundError,
    QueueTimeoutError,
    SandboxTerminalStateError,
)

from harness.config.core import DaytonaV2Config
from harness.core.sandbox.abandoned import set_abandoned_sink
from harness.core.sandbox.platform_secrets import placeholder_marker
from harness.core.sandbox.providers._daytona_v2_client import DaytonaV2Connection, classify
from harness.core.sandbox.providers._daytona_v2_costs import cost_hours
from harness.core.sandbox.providers.daytona_v2 import DaytonaV2Provider
from harness.core.sandbox.providers.daytona_v2_runtime import DaytonaV2Runtime, idle_policy
from harness.core.sandbox.providers.daytona_v2_secrets import (
    PLACEHOLDER_PATTERN,
    DaytonaV2SecretReconciler,
    attachments,
)
from harness.core.sandbox.runtime import (
    DiskCopyTooLarge,
    RuntimeState,
    SandboxFailureKind,
    SandboxGoneError,
    SandboxRateLimitedError,
    SandboxTransientError,
)

REF = "sbx_abc-us-east-ash-1"


def _error(cls=DaytonaError, message="refused", **fields):
    exc = cls(message)
    for name, value in fields.items():
        setattr(exc, name, value)
    return exc


def _sandbox(state="started", *, life_s=86_400.0, **fields):
    sandbox = MagicMock()
    sandbox.id, sandbox.state = REF, state
    sandbox.cpu_max, sandbox.memory_max_mib, sandbox.disk_max_mib = 1, 4096, 10_240
    sandbox.created_at = None
    sandbox.lifecycle_policy = SimpleNamespace(
        timeout_at=datetime.now(UTC) + timedelta(seconds=life_s)
    )
    for call in (
        "refresh_data", "pause", "resume", "start", "stop", "wait", "delete",
        "update_lifecycle_policy", "get_secrets", "replace_secrets",
    ):
        setattr(sandbox, call, AsyncMock())
    for name, value in fields.items():
        setattr(sandbox, name, value)
    return sandbox


def _runtime(sandbox, *, rest_action="pause"):
    return DaytonaV2Runtime(
        MagicMock(), sandbox, max_timeout_s=86_400, idle_window_s=1800,
        rest_action=rest_action,
    )


def _provider(api=None, **config):
    provider = DaytonaV2Provider(DaytonaV2Config(api_key="test", **config), "/home/workspace")
    provider._connection = SimpleNamespace(api=api or MagicMock(), http=MagicMock())
    return provider


class TestClassifyError:
    @pytest.mark.parametrize(
        ("exc", "kind"),
        [
            (_error(NotFoundError, code="FILE_NOT_FOUND", source="DAYTONA_DAEMON"),
             SandboxFailureKind.PATH_ABSENT),
            (_error(NotFoundError, code="NOT_FOUND", source="DAYTONA_API"),
             SandboxFailureKind.SANDBOX_GONE),
            (_error(NotFoundError, code="NOT_FOUND", source="DAYTONA_PROXY"),
             SandboxFailureKind.SANDBOX_GONE),
            # Any other 404 does not say the sandbox is gone.
            (_error(NotFoundError, code="IMAGE_NOT_FOUND", source="DAYTONA_API"),
             SandboxFailureKind.UNKNOWN),
            # Paused under a call: the reconnect decides, never this.
            (_error(ConflictError, code="SANDBOX_NOT_RUNNING", status_code=409),
             SandboxFailureKind.TRANSIENT),
            (_error(ConflictError, code="SANDBOX_TRANSITION_IN_PROGRESS", status_code=409),
             SandboxFailureKind.TRANSIENT),
            (_error(status_code=429), SandboxFailureKind.TRANSIENT),
            (_error(status_code=503), SandboxFailureKind.TRANSIENT),
            # A plan's own limit is a 429 that no retry clears.
            (_error(code="LIMIT_EXCEEDED", status_code=429), SandboxFailureKind.UNKNOWN),
            # A bad key must never authorize replacing a sandbox.
            (_error(AuthenticationError, code="UNAUTHORIZED", status_code=401),
             SandboxFailureKind.UNKNOWN),
        ],
    )
    def test_kind_follows_the_type_and_code(self, exc, kind):
        assert classify(exc) is kind


class TestStopAndStart:
    @pytest.mark.asyncio
    async def test_a_stop_keeps_the_memory(self):
        sandbox = _sandbox()
        await _runtime(sandbox).stop()
        sandbox.pause.assert_awaited_once()
        sandbox.stop.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("force", "stops"), [(False, 0), (True, 1)])
    async def test_a_stop_waits_out_one_under_way(self, force, stops):
        """Daytona refuses a stop of a sandbox on its way to a pause."""
        sandbox = _sandbox("pausing")

        async def wait(**_):
            sandbox.state = "paused"

        async def resume(**_):
            sandbox.state = "started"

        sandbox.wait.side_effect, sandbox.resume.side_effect = wait, resume
        await _runtime(sandbox).stop(force=force)
        sandbox.pause.assert_not_awaited()
        assert sandbox.stop.await_count == stops

    @pytest.mark.asyncio
    @pytest.mark.parametrize("rest_action,force", [("pause", True), ("stop", False)])
    async def test_memory_that_must_go_goes(self, rest_action, force):
        sandbox = _sandbox()
        await _runtime(sandbox, rest_action=rest_action).stop(force=force)
        sandbox.pause.assert_not_awaited()
        sandbox.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_sandbox_that_cannot_pause_is_stopped(self):
        sandbox = _sandbox()
        failed = SandboxTerminalStateError.__new__(SandboxTerminalStateError)
        failed.state, failed.reason = "error", "no room"
        sandbox.pause.side_effect = failed
        await _runtime(sandbox).stop()
        sandbox.stop.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("state", "releases", "stopped"), [("paused", True, 1), ("stopped", True, 0), ("started", False, 0)]
    )
    async def test_release_touches_only_a_paused_sandbox(self, state, releases, stopped):
        """Daytona refuses to stop a paused one, so it is resumed first."""
        sandbox = _sandbox(state)

        async def resume(**_):
            sandbox.state = "started"

        async def stop(**_):
            assert sandbox.state == "started"
            sandbox.state = "stopped"

        sandbox.resume.side_effect, sandbox.stop.side_effect = resume, stop
        assert await _runtime(sandbox).release_memory() is releases
        assert sandbox.stop.await_count == sandbox.resume.await_count == stopped

    @pytest.mark.asyncio
    async def test_a_release_cut_after_its_resume_still_stops(self):
        """Left running, the computer would read stopped and never be looked at."""
        sandbox, resumed = _sandbox("paused"), asyncio.Event()

        async def resume(**_):
            resumed.set()
            await asyncio.sleep(0.01)
            sandbox.state = "started"

        sandbox.resume.side_effect = resume
        release = asyncio.create_task(_runtime(sandbox).release_memory())
        await resumed.wait()
        release.cancel()
        await asyncio.sleep(0)
        release.cancel()  # as when a shutdown meets the sweep's own timeout
        with pytest.raises(asyncio.CancelledError):
            await release
        sandbox.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_resume_that_loses_the_memory_starts_from_disk(self):
        sandbox = _sandbox("paused")
        lost = SandboxTerminalStateError.__new__(SandboxTerminalStateError)
        lost.state, lost.reason = "stopped", "snapshot unreadable"

        async def resume(**_):
            sandbox.state = "stopped"
            raise lost

        async def start(**_):
            sandbox.state = "started"

        sandbox.resume.side_effect, sandbox.start.side_effect = resume, start
        await _runtime(sandbox).start()
        sandbox.start.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("state", "call"), [("stopped", "start"), ("paused", "resume")])
    async def test_a_start_with_no_room_is_not_left_waiting(self, state, call):
        """Daytona would hold it for a day, then run a computer nobody uses."""
        sandbox = _sandbox(state)
        getattr(sandbox, call).side_effect = QueueTimeoutError(REF, state, operation=call)
        with pytest.raises(QueueTimeoutError):
            await _runtime(sandbox).start(timeout=60)
        sent = getattr(sandbox, call).await_args_list
        assert len(sent) == 1
        assert sent[0].kwargs["queue_timeout_seconds"] <= sent[0].kwargs["timeout"] <= 60

    @pytest.mark.asyncio
    async def test_a_read_behind_a_finished_transition_says_where_it_ended(self):
        sandbox = _sandbox("paused")
        runtime = _runtime(sandbox)
        runtime.note_reached()
        sandbox.state = "pausing"
        assert await runtime.get_state() is RuntimeState.STOPPED
        # Only the way there: a transition to elsewhere is a new one.
        sandbox.state = "stopping"
        assert await runtime.get_state() is RuntimeState.STOPPING

    @pytest.mark.asyncio
    async def test_a_destroyed_sandbox_reads_gone(self):
        with pytest.raises(SandboxGoneError):
            await _runtime(_sandbox("destroying")).refresh_state()


class TestLimits:
    def test_no_idle_timer_is_sent_without_an_action(self):
        """Daytona refuses the two together."""
        assert idle_policy(0, default_s=1800, action="pause") == {"idle_expiry_seconds": -1}
        assert idle_policy(None, default_s=1800, action="pause") == {
            "idle_expiry_seconds": 1800, "on_idle_timeout": "pause",
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("life_s", "renewed"), [(80_000, 0), (30_000, 1)])
    async def test_a_run_in_use_is_renewed_past_its_half(self, life_s, renewed):
        sandbox = _sandbox(life_s=life_s)
        await _runtime(sandbox)._renew_life()
        assert sandbox.update_lifecycle_policy.await_count == renewed


class TestSizes:
    @pytest.mark.asyncio
    async def test_a_tier_is_sent_in_cores_and_read_back_in_vcpu(self):
        """Usage is recorded in vCPU, so a core read as one would halve it."""
        provider = _provider()
        sent = provider._resources(provider._config.resource_tiers["max"])
        assert sent.cpu_max == provider._config.resource_tiers["max"].cpu / 2

        api = SimpleNamespace(get=AsyncMock(return_value=_sandbox("paused", cpu_max=2)))
        size = await _provider(api).allocation(REF)
        assert (size.state, size.cpu, size.memory_gb, size.disk_gb) == (
            RuntimeState.STOPPED, 4, 4, 10,
        )


class TestLookup:
    @pytest.mark.asyncio
    async def test_another_platforms_id_is_gone_without_asking(self):
        """Daytona answers one with an unknown region, which no start gets past."""
        api = SimpleNamespace(get=AsyncMock())
        with pytest.raises(SandboxGoneError):
            await _provider(api).get("docker-7b9612f8fdc6")
        api.get.assert_not_awaited()


class TestCreate:
    def _api(self, *creates, image=None, listed=()):
        async def images_iter(**_):
            for item in listed:
                yield item

        return SimpleNamespace(
            create=AsyncMock(side_effect=creates),
            find_by_name=AsyncMock(return_value=[]),
            images=SimpleNamespace(
                get=AsyncMock(side_effect=image or _error(NotFoundError, code="NOT_FOUND")),
                iter=images_iter, build=AsyncMock(),
            ),
        )

    @pytest.mark.asyncio
    async def test_a_missing_image_falls_back_to_the_newest_of_its_family(self):
        probe = _provider()
        wanted = probe._image_name([])
        older, newer = (
            SimpleNamespace(name=f"{wanted.family}-t1-{tag}", status="ready",
                            created_at=datetime(2026, 12, day, tzinfo=UTC))
            for tag, day in (("0000000a", 1), ("0000000b", 2))
        )
        missing = _error(NotFoundError, code="IMAGE_NOT_FOUND", status_code=404)
        api = self._api(missing, _sandbox(), listed=(older, newer))
        await _provider(api).create()
        assert [c.args[0] for c in api.create.await_args_list] == [str(wanted), newer.name]
        api.images.build.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_size_of_the_owners_own_needs_no_image_of_its_own(self):
        api = self._api(_sandbox())
        await _provider(api).create(tier="c6-m16-d30")
        sent = api.create.await_args.kwargs["resources"]
        assert (sent.cpu_max, sent.memory_max_mib, sent.disk_max_mib) == (3, 16 * 1024, 30 * 1024)
        api.images.build.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_programs_are_told_the_memory_a_new_sandbox_does_not_show(self):
        """It shows about 2 GB at any size: DuckDB would spill to disk past 1.5
        and Node die at 1.1."""
        api = self._api(_sandbox())
        await _provider(api).create(tier="c6-m16-d30")
        env = api.create.await_args.kwargs["env"]
        assert env["SLURM_MEM_PER_NODE"] == "16G"
        assert env["NODE_OPTIONS"] == "--max-old-space-size=8192"
        assert env["OMP_NUM_THREADS"] == "6"

    @pytest.mark.asyncio
    async def test_a_create_that_may_have_landed_is_handed_to_the_sweep(self):
        reported = AsyncMock()
        set_abandoned_sink(reported)
        try:
            api = self._api(_error(status_code=503, source="DAYTONA_API"))
            with pytest.raises(DaytonaError):
                await _provider(api).create()
        finally:
            set_abandoned_sink(None)
        (kind, name, _), _ = reported.await_args
        assert (kind, name) == ("daytona_v2", api.create.await_args.kwargs["name"])

    @pytest.mark.asyncio
    async def test_a_create_cut_after_the_sandbox_exists_deletes_it(self, monkeypatch):
        monkeypatch.setattr(
            DaytonaV2Runtime, "trust_egress_ca", AsyncMock(side_effect=asyncio.CancelledError)
        )
        api = self._api(_sandbox())
        api.get, api.delete = AsyncMock(return_value=_sandbox()), AsyncMock()
        provider = _provider(api)
        with pytest.raises(asyncio.CancelledError):
            await provider.create(platform_secret_bindings={"FMP_API_KEY": "ns-fmp"})
        # By its id: search by name does not know it yet.
        api.find_by_name.assert_not_awaited()
        api.delete.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_copy_starts_from_its_sources_image(self, monkeypatch):
        """Any other image is right too, but then the whole difference between
        the two images travels."""
        copied = AsyncMock()
        monkeypatch.setattr("harness.core.sandbox.providers.daytona_v2.copy_disk", copied)
        api = self._api(_sandbox(id="sbx_new"))
        api.get = AsyncMock(return_value=_sandbox(image=SimpleNamespace(id="img_old")))
        # Its caller has the id before the long part begins.
        told = AsyncMock(side_effect=lambda _: copied.assert_not_awaited())
        made = await _provider(api).create(copy_of=REF, on_created=told)
        told.assert_awaited_once_with("sbx_new")
        assert api.create.await_args.args[0] == "img_old"
        source, target = copied.await_args.args
        assert (source.id, target.id, made.id) == (REF, "sbx_new", "sbx_new")

    @pytest.mark.asyncio
    async def test_a_copy_that_failed_deletes_only_the_new_sandbox(self, monkeypatch):
        monkeypatch.setattr(
            "harness.core.sandbox.providers.daytona_v2.copy_disk",
            AsyncMock(side_effect=DiskCopyTooLarge(2, 1)),
        )
        new = _sandbox(id="sbx_new")
        api = self._api(new)
        api.get = AsyncMock(side_effect=lambda ref, **_: _sandbox(id=ref))
        api.delete = AsyncMock()
        with pytest.raises(DiskCopyTooLarge):
            await _provider(api).create(copy_of=REF)
        api.delete.assert_awaited_once()
        assert api.delete.await_args.args[0].id == "sbx_new"

    @pytest.mark.asyncio
    async def test_an_unfinished_build_elsewhere_is_worth_a_retry(self):
        missing = _error(NotFoundError, code="IMAGE_NOT_FOUND", status_code=404)
        api = self._api(missing)
        api.images.build.side_effect = _error(
            ConflictError, code="IMAGE_NAME_TAKEN", status_code=409
        )
        with pytest.raises(SandboxTransientError):
            await _provider(api, image_auto_create=True).create()


class TestSecrets:
    SECRET = SimpleNamespace(
        name="ns-fmp", value="v",
        definition=SimpleNamespace(
            sandbox_env_var="FMP_API_KEY", hosts=("example.com",), description="d"
        ),
    )

    def test_a_placeholder_is_known_by_its_shape(self):
        assert re.fullmatch(PLACEHOLDER_PATTERN, "dtns_" + "a1B2" * 8)
        assert not re.fullmatch(PLACEHOLDER_PATTERN, "real-key-value")
        assert attachments({"B": "s-b", "A": "s-a"}) == [
            {"name": "s-a", "env": "A"}, {"name": "s-b", "env": "B"},
        ]

    @pytest.mark.asyncio
    async def test_the_fleet_is_given_a_marker_and_no_shared_value(self):
        api = SimpleNamespace(
            secrets=SimpleNamespace(set=AsyncMock(return_value=SimpleNamespace(name="ns-fmp")))
        )
        made = await DaytonaV2SecretReconciler(api)._reconcile_one(self.SECRET)
        assert made.placeholder == placeholder_marker("FMP_API_KEY")
        assert "v" not in (made.name, made.placeholder)

    @pytest.mark.asyncio
    async def test_a_first_write_another_worker_beat_is_written_again(self, monkeypatch):
        monkeypatch.setattr(
            "harness.core.sandbox.platform_secrets.asyncio.sleep", AsyncMock()
        )
        beaten = _error(ConflictError, "created concurrently", status_code=409)
        write = AsyncMock(side_effect=[beaten, SimpleNamespace(name="ns-fmp")])
        api = SimpleNamespace(secrets=SimpleNamespace(set=write))
        made = await DaytonaV2SecretReconciler(api).reconcile([self.SECRET])
        assert [secret.name for secret in made] == ["ns-fmp"]
        assert write.await_count == 2


@pytest.mark.asyncio
async def test_a_sandbox_a_moved_computer_left_is_deleted_by_its_id():
    """Search by name finds nothing under an id, which would read as gone."""
    sandbox = _sandbox("paused")
    api = SimpleNamespace(
        get=AsyncMock(return_value=sandbox), delete=AsyncMock(),
        find_by_name=AsyncMock(return_value=[]),
    )
    provider = _provider(api)

    assert await provider.remove_abandoned(REF)
    api.delete.assert_awaited_once()

    api.get.side_effect = _error(NotFoundError, "no such sandbox")
    assert await provider.remove_abandoned(REF)

    api.get.side_effect = _error(DaytonaError, "no answer")
    with pytest.raises(DaytonaError):
        await provider.remove_abandoned(REF)


class TestEgressCertificate:
    """HTTPS arrives re-signed by the host's own proxy, and a pause may end on
    another host."""

    def _runtime(self, said, *, exit_code=0):
        runtime = _runtime(_sandbox("paused"))
        runtime.exec = AsyncMock(
            return_value=SimpleNamespace(stdout=said, stderr="no", exit_code=exit_code)
        )
        runtime.list_sessions = AsyncMock(return_value=[SimpleNamespace(session_id="app")])
        runtime.delete_session = AsyncMock()
        return runtime

    @pytest.mark.asyncio
    async def test_an_app_that_read_the_last_hosts_certificate_is_ended(self):
        runtime = self._runtime("replaced\n")
        await runtime.trust_egress_ca()
        runtime.delete_session.assert_awaited_once_with("app")

    @pytest.mark.parametrize(("said", "exit_code"), [("", 0), ("\n", 0), ("", 1)])
    @pytest.mark.asyncio
    async def test_it_runs_on_otherwise_and_no_failure_stops_a_start(
        self, said, exit_code
    ):
        runtime = self._runtime(said, exit_code=exit_code)
        await runtime.trust_egress_ca()
        runtime.delete_session.assert_not_awaited()

        runtime.exec.side_effect = RuntimeError("unreachable")
        await runtime.trust_egress_ca()


def _bill(windows=(), periods=()):
    return {"windows": list(windows), "storage_periods": list(periods)}


def _window(start, *, seconds=300, cores=0.125, gib=0.5, cpu=0.12, mem=0.08, disk=0.0001,
            extra=0.0, priced=True):
    return {
        "window_start": start, "priced": priced,
        "usage": {
            "duration_seconds": seconds,
            "billable_cpu_core_seconds": cores * seconds,
            "billable_mem_gib_seconds": gib * seconds,
        },
        "list_cents": {"cpu": cpu, "mem": mem, "disk": disk, "total": cpu + mem + disk + extra},
    }


class TestCosts:
    def test_the_bill_adds_up_by_the_hour(self):
        paused, stopped, other = (
            {"period_start": "2026-12-29T16:00:00Z", "kind": kind,
             "storage_gib_seconds": 3600.0 * gib, "list_cents": cents}
            for kind, gib, cents in (
                ("sandbox_paused", 3.2, 0.07), ("sandbox_stopped", 0.1, 0.002),
                ("sandbox_forked", 1, 0.5),
            )
        )
        first, second = cost_hours(_bill(
            [_window("2026-12-29T15:50:00Z"),
             _window("2026-12-29T15:55:00Z", extra=5.0, priced=False)],
            [paused, stopped, other],
        ))
        assert (first.hour.hour, first.running_seconds, first.priced) == (15, 600, False)
        # Billed in cores, kept in vCPU.
        assert (first.vcpu_seconds, first.memory_gib_seconds) == (150, 300)
        assert (first.usd_cpu, first.usd_memory, first.usd_other) == pytest.approx(
            (0.0024, 0.0016, 0.05)
        )
        assert (second.hour.hour, second.running_seconds, second.priced) == (16, 0, True)
        assert (second.paused_gib_seconds, second.stopped_gib_seconds) == (11520, 360)
        assert (second.usd_paused, second.usd_stopped, second.usd_other) == pytest.approx(
            (0.0007, 0.00002, 0.005)
        )

    @pytest.mark.asyncio
    async def test_the_key_goes_only_where_daytona_says_the_bill_is(self):
        seen = []

        def answer(request):
            seen.append(request)
            if request.url.path == "/config":
                return httpx.Response(200, json={"analytics_url": "https://bills.example"})
            return httpx.Response(200, json=_bill([_window("2026-12-29T15:00:00Z")]))

        connection = _bills(answer)
        since = datetime(2026, 12, 29, 15, tzinfo=UTC)
        for _ in range(2):
            await connection.bill(REF, since, since + timedelta(hours=1))
        assert [r.url.host for r in seen] == ["api.daytona.com", "bills.example", "bills.example"]
        assert "authorization" not in seen[0].headers
        assert seen[1].headers["authorization"] == "Bearer dt-key"
        assert dict(seen[1].url.params) == {
            "from": "2026-12-29T15:00:00+00:00", "to": "2026-12-29T16:00:00+00:00",
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "error", "says"),
        [(429, SandboxRateLimitedError, "rate limit"), (403, PermissionError, "read:spending")],
    )
    async def test_a_refused_read_says_why(self, status, error, says):
        connection = _bills(
            lambda r: httpx.Response(200, json={"analytics_url": "https://bills.example"})
            if r.url.path == "/config" else httpx.Response(status)
        )
        now = datetime.now(UTC)
        with pytest.raises(error, match=says):
            await connection.bill(REF, now, now)


def _bills(answer):
    connection = object.__new__(DaytonaV2Connection)
    connection._http = httpx.AsyncClient(transport=httpx.MockTransport(answer))
    connection._api_key, connection._bills = "dt-key", None
    return connection
