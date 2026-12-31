"""The command watcher's pass: what it does with each job it reads, and when
it keeps a computer up. The policy it applies is ``test_command_settle.py``'s.

The hour after the thread's work is the computer's own idle stop, so the
keep-awake rule is pinned to stop the computer when the hour ends, not a
whole idle timeout later.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from harness.core.sandbox.jobs.protocol import JobState, Outbox
from src.server.database.runs.command_runs import Outcome
from src.server.services.commands import settle
from src.server.services.commands import watcher as w
from src.server.services.workspace_manager import IdleWindow

AFTER_TURN_LIMIT = settle.AFTER_TURN_LIMIT
NOW = datetime(2026, 10, 24, 14, 0, tzinfo=timezone.utc)
THREAD = "11111111-1111-1111-1111-111111111111"
COMPUTER = "33333333-3333-3333-3333-333333333333"


def _row(command_id="bg-000000000001", **over):
    row = {
        "command_id": command_id,
        "conversation_thread_id": THREAD,
        "workspace_id": "22222222-2222-2222-2222-222222222222",
        "computer_id": COMPUTER,
        "handed_off_at": NOW - timedelta(minutes=10),
        "stopped_by": None,
        "job_ref": {
            "command_id": command_id,
            "state_dir": f"/r/.system/jobs/{command_id}",
            "log_path": f"/r/w/{command_id}.log",
            "trace_path": f"/r/.system/trace/{command_id}.jsonl",
            "log_relpath": f"w/{command_id}.log",
        },
    }
    row.update(over)
    return row


def _state(**over):
    state = dict(found=True, exit_code=None, vanished=False, tail="")
    state.update(over)
    return JobState(**state)


@pytest.mark.parametrize(
    "computer, reach",
    [
        ({"status": "running", "provider_ref": "sbx"}, "running"),
        ({"status": "running", "provider_ref": None}, "gone"),
        ({"status": "creating"}, "between"),
        ({"status": "starting", "provider_ref": "sbx"}, "between"),
        ({"status": "stopping", "provider_ref": "sbx"}, "between"),
        ({"status": "stopped", "provider_ref": "sbx"}, "gone"),
        ({"status": "stopped", "provider_ref": "sbx", "kind": "daytona"}, "gone"),
        ({"status": "stopped", "provider_ref": "sbx", "kind": "ssh"}, "own_stopped"),
        ({"status": "stopped", "provider_ref": None, "kind": "ssh"}, "gone"),
        ({"status": "error"}, "gone"),
        ({"status": "deleted"}, "gone"),
        (None, "gone"),
    ],
)
def test_only_a_settled_computer_has_its_jobs_judged(computer, reach):
    assert w.computer_reach(computer) == reach


# --- keeping the computer up -------------------------------------------------

TIMEOUT_S = 3000  # the idle sweep's: auto-stop 3600 less 600


def test_no_stamp_for_a_computer_the_sweep_never_stops_or_that_outlasts_the_need():
    assert not w.keep_awake_due(None, None, NOW)
    window = IdleWindow(NOW + timedelta(minutes=50), TIMEOUT_S)
    assert not w.keep_awake_due(window, NOW + timedelta(minutes=40), NOW)


def test_the_hour_is_met_by_one_stamp_that_lands_the_stop_on_its_end():
    # Turn ended at NOW-10m with the computer stamped then: the sweep would
    # stop it at NOW+40m, ten minutes before the hour runs out.
    turn_end = NOW - timedelta(minutes=10)
    window = IdleWindow(turn_end + timedelta(seconds=TIMEOUT_S), TIMEOUT_S)
    need = turn_end + settle.AFTER_TURN
    assert w.keep_awake_due(window, need, NOW)
    # Any earlier and the stamp would leave the stop short of the hour.
    early = turn_end + timedelta(minutes=5)
    assert not w.keep_awake_due(window, need, early)


def test_an_open_ended_cover_stamps_only_as_the_stop_draws_near():
    far = IdleWindow(NOW + timedelta(minutes=30), TIMEOUT_S)
    near = IdleWindow(NOW + w.KEEP_AWAKE_LEAD - timedelta(seconds=1), TIMEOUT_S)
    passed = IdleWindow(NOW - timedelta(minutes=1), TIMEOUT_S)
    assert not w.keep_awake_due(far, None, NOW)
    assert w.keep_awake_due(near, None, NOW)
    assert w.keep_awake_due(passed, None, NOW)


def test_keep_awake_lasts_to_an_hour_past_a_wakeup_due_inside_the_hour_and_no_longer():
    """The computer is kept up through the fire's hour, then stops with it."""
    turn_end = NOW - timedelta(minutes=10)
    fire = NOW + timedelta(minutes=40)
    row = _row(handed_off_at=turn_end - timedelta(minutes=1))
    need = w._need_until([row], {THREAD: settle.Coverage(last_end=turn_end, next_fire=fire)})
    assert need == fire + settle.AFTER_TURN
    # The sweep would stop it at NOW+80m, before then: one stamp, made once
    # it lands the stop on that end and not before.
    window = IdleWindow(NOW + timedelta(minutes=80), TIMEOUT_S)
    stamp_at = need - timedelta(seconds=TIMEOUT_S)
    assert not w.keep_awake_due(window, need, stamp_at - timedelta(minutes=1))
    assert w.keep_awake_due(window, need, stamp_at)
    # A wakeup next week leaves the need at the hour, which that stop outlasts.
    far = w._need_until([row], {THREAD: settle.Coverage(last_end=turn_end, next_fire=NOW + timedelta(days=7))})
    assert far == turn_end + settle.AFTER_TURN
    assert not w.keep_awake_due(window, far, NOW)


def test_a_computer_active_a_moment_ago_is_not_stamped_again():
    """Read off the computer's own last activity, by any worker: a short
    idle timeout would otherwise have every pass stamp it."""
    short = 300  # the sweep's floor, inside the lead

    def active(ago):
        return IdleWindow(NOW - ago + timedelta(seconds=short), short)

    assert not w.keep_awake_due(active(timedelta(seconds=30)), None, NOW)
    assert w.keep_awake_due(active(w.KEEP_AWAKE_MIN_GAP), None, NOW)


# --- one computer's pass -----------------------------------------------------


def _computer(**over):
    computer = {
        "computer_id": COMPUTER,
        "kind": "docker",
        "status": "running",
        "provider_ref": "sbx-1",
        "is_always_on": False,
        "last_activity_at": NOW,
    }
    computer.update(over)
    return computer


class _Harness:
    """Patches the pass's edges; ``calls`` records their order. The watcher and
    the stop it hands off to share one ``jobs`` module, so a job a stop ended
    reads back as stopped."""

    def __init__(
        self,
        computer,
        states,
        *,
        window=IdleWindow(NOW + timedelta(minutes=50), TIMEOUT_S),
        machine_runs=False,
        unanswered=None,
    ):
        # A stopped computer whose machine still marks it running.
        self.machine_runs = machine_runs
        # What reaching the computer raises: its machine away.
        self.unanswered = unanswered
        self.calls = MagicMock()
        self.runtime = MagicMock()
        self.manager = MagicMock()
        self.manager.idle_stop_window.return_value = window
        self.manager.keep_computer_alive = AsyncMock(return_value=True)
        self.computer = computer
        self.states = states
        self.stopped: set[str] = set()
        self.judged: dict = {}
        self.read = AsyncMock(side_effect=self._read)
        self.trace = [{"tool": "t"}]
        self.outbox = Outbox()
        self.read_end = AsyncMock(side_effect=self._read_end)
        self.mirror = AsyncMock()
        self.finalize_wins = True
        # Whether the finalize runs the outbox's stores, as the real one does
        # on its connection.
        self.store = False
        # The row the finalize that won returned.
        self.ended: dict | None = None
        # What a fresh read of the threads finds before the hour's stop.
        self.fresh_coverage: dict = {}

    async def _read_end(self, exec_fn, ref, *, trace):
        return (self.trace if trace else None), self.outbox

    async def _read(self, exec_fn, refs, **kw):
        self.calls.read([r.command_id for r in refs])
        return {
            r.command_id: (
                _state(vanished=True, stopped=True, tail="end")
                if r.command_id in self.stopped
                else self.states[r.command_id]
            )
            for r in refs
        }

    def __enter__(self):
        runtime, calls = self.runtime, self.calls

        @asynccontextmanager
        async def jobs_runtime(computer):
            if self.unanswered is not None:
                raise self.unanswered
            reached = computer and (computer.get("status") == "running" or self.machine_runs)
            yield runtime if reached else None

        async def finalize(judged, outcome, **kw):
            """The real finalize's outbox steps, on a connection that writes
            nothing: each part prepared before the row is written, stored in a
            savepoint of its own, and what was saved streamed once it won."""
            from src.server.database.runs import command_runs

            command_id = judged["command_id"]
            calls.finalize(command_id, outcome, **kw)
            self.judged[command_id] = judged
            outbox = kw.get("outbox")
            parts = outbox.parts if outbox else ()
            prepared = [await command_runs._prepare(command_id, part) for part in parts]
            saved = [ok for ok, _ in prepared]
            if not self.finalize_wins:
                return None
            ended = {**judged, "status": outcome.status}
            if outbox is not None:
                ended["outbox_report"] = outbox.report(saved)
                ended["outbox_layers"] = outbox.entries(saved)
                if self.store:
                    await command_runs._store_outbox(_Conn(), ended, outbox, prepared, saved)
                outbox.emit(saved)
            self.ended = ended
            return ended

        async def discard(exec_fn, refs):
            calls.discard([r.command_id for r in refs])

        async def end_jobs(exec_fn, jobs_dir, command_ids, *, mark):
            calls.end_jobs(list(command_ids), mark=mark)
            self.stopped.update(command_ids)
            return len(command_ids)

        async def request_stop(command_id, by, *, over=None):
            calls.request_stop(command_id, by, over=over)
            return {**self._rows[command_id], "stopped_by": by}

        jobs = w.jobs
        self._patches = [
            patch("src.server.database.computer.get_computer", new=AsyncMock(return_value=self.computer)),
            patch(
                "src.server.services.workspace_manager.WorkspaceManager.current",
                return_value=self.manager,
            ),
            patch.object(w, "computer_jobs_runtime", jobs_runtime),
            patch.object(jobs, "read_job_states", new=self.read),
            patch.object(jobs, "read_job_end", new=self.read_end),
            patch.object(jobs, "discard_jobs", new=discard),
            patch.object(jobs, "end_jobs", new=end_jobs),
            patch.object(w.cr_db, "finalize", new=finalize),
            patch.object(w.cr_db, "request_stop", new=request_stop),
            patch.object(
                w.cr_db,
                "thread_coverage",
                new=AsyncMock(side_effect=lambda threads: self.fresh_coverage),
            ),
            patch.object(settle, "_nudge_hook_drainer", new=lambda: calls.nudge()),
            patch.object(settle, "mirror_after_end", new=self.mirror),
        ]
        for p in self._patches:
            p.start()
        return self

    def rows(self, rows):
        self._rows = {r["command_id"]: r for r in rows}
        return rows

    def __exit__(self, *exc):
        for p in reversed(self._patches):
            p.stop()

    def order(self):
        return [c[0] for c in self.calls.mock_calls]

    def outcomes(self):
        return {c.args[0]: c.args[1] for c in self.calls.finalize.call_args_list}


async def _pass(h, rows, coverage=None, holdable=None):
    cov = {THREAD: coverage or settle.Coverage(last_end=NOW - timedelta(minutes=5))}
    return await w.CommandWatcher()._check_computer(
        COMPUTER, h.rows(rows), cov, NOW, {} if holdable is None else holdable
    )


@pytest.mark.asyncio
async def test_one_read_settles_ended_jobs_with_their_tail_and_trace_then_drops_their_state():
    ok, bad, run = _row("bg-00000000000a"), _row("bg-00000000000b"), _row("bg-00000000000c")
    states = {
        "bg-00000000000a": _state(exit_code=0, tail="done\n"),
        "bg-00000000000b": _state(exit_code=3, tail="boom\n"),
        "bg-00000000000c": _state(),
    }
    with _Harness(_computer(), states) as h:
        ended = await _pass(h, [ok, bad, run])

    assert ended == 2
    h.calls.read.assert_called_once_with(["bg-00000000000a", "bg-00000000000b", "bg-00000000000c"])
    h.calls.finalize.assert_any_call(
        "bg-00000000000a", Outcome("completed", exit_code=0), tail="done\n",
        trace=[{"tool": "t"}], outbox=None, oom_kill_on=None,
    )
    h.calls.finalize.assert_any_call(
        "bg-00000000000b", Outcome("failed", "exit", 3), tail="boom\n",
        trace=[{"tool": "t"}], outbox=None, oom_kill_on=None,
    )
    # Each job's state goes only after its finalize, so a pass that dies
    # between them still finds the job ended rather than gone.
    calls = [(c[0], c.args[0]) for c in h.calls.mock_calls if c[0] in ("finalize", "discard")]
    assert calls == [
        ("finalize", "bg-00000000000a"), ("discard", ["bg-00000000000a"]),
        ("finalize", "bg-00000000000b"), ("discard", ["bg-00000000000b"]),
    ]
    h.calls.nudge.assert_called()
    # The trace is read and left for the discard: a finalize that fails finds
    # it again on the next pass.
    assert all(c.kwargs == {"trace": True} for c in h.read_end.await_args_list)
    # Each end recorded is the mirror's to judge; the running one is not.
    assert [c.args[0]["command_id"] for c in h.mirror.await_args_list] == [
        "bg-00000000000a", "bg-00000000000b",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state",
    [_state(exit_code=0, tail="done\n"), _state(vanished=True)],
    ids=["ended", "lost"],
)
async def test_a_failed_trace_read_leaves_the_row_and_its_trace_for_the_next_pass(state):
    """A finalize with no trace, then the discard, would lose the MCP calls
    the read was kept for."""
    row = _row("bg-00000000000a")
    with _Harness(_computer(), {"bg-00000000000a": state}) as h:
        h.read_end.side_effect = w.jobs.JobReplyError("no reply")
        assert await _pass(h, [row]) == 0
    h.calls.finalize.assert_not_called()
    h.calls.discard.assert_not_called()


#: A job's chart layers are taken by finance's command outbox.
finance = pytest.mark.pack("finance")

_ENTRY = {
    "workspace_id": "22222222-2222-2222-2222-222222222222",
    "chart_id": "NVDA:1day", "symbol": "NVDA", "timeframe": "1day",
    "layer_id": "x", "title": "X", "summary": None, "as_of": None,
}


def _layer_line() -> str:
    import json

    # The layer contract's own sample, kept with chartkit's suite.
    from libs.chartkit.tests.samples import sample

    return json.dumps(sample("intraday"))


def _typed_layer_line() -> str:
    """``_layer_line`` as ``job_outbox.publish`` writes it, its kind first."""
    import json

    from chartkit.protocol import OUTBOX_KIND

    return json.dumps({"kind": OUTBOX_KIND, **json.loads(_layer_line())})


class _Conn:
    """A finalize's connection that runs savepoints and writes nothing: a
    savepoint left by an exception is rolled back, clearing a failed
    transaction as Postgres does."""

    def __init__(self) -> None:
        from types import SimpleNamespace

        from psycopg.pq import TransactionStatus

        self.info = SimpleNamespace(transaction_status=TransactionStatus.INTRANS)

    def transaction(self):
        return _Savepoint(self)

    def cursor(self, **kw):
        cursor = MagicMock()
        cursor.execute = AsyncMock()
        return _Nothing(cursor)


class _Savepoint:
    def __init__(self, conn: _Conn) -> None:
        self.conn = conn

    async def __aenter__(self):
        return None

    async def __aexit__(self, kind, *exc) -> bool:
        from psycopg.pq import TransactionStatus

        if kind is not None:
            self.conn.info.transaction_status = TransactionStatus.INTRANS
        return False


class _Nothing:
    def __init__(self, value=None) -> None:
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *exc) -> bool:
        return False


@pytest.fixture
def writer():
    w_ = MagicMock()
    with patch("langgraph.config.get_stream_writer", return_value=w_):
        yield w_


@finance
@pytest.mark.asyncio
async def test_an_ended_jobs_layers_are_stored_by_its_finalize_then_streamed(writer):
    """A handed-off job's chart layers are validated when it is settled, in
    the workspace it ran in, and handed to the finalize, which stores them
    with the end; they stream only once it has, and the outbox is discarded
    after."""
    row = _row("bg-00000000000a")
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h, patch(
        "src.packs.finance.database.chart_annotation.add_layers", new=AsyncMock()
    ) as add:
        writer.side_effect = lambda _: h.calls.event()
        h.outbox = Outbox((_layer_line(),))
        assert await _pass(h, [row]) == 1
    # Never stored apart from the finalize.
    add.assert_not_awaited()
    outbox = h.calls.finalize.call_args.kwargs["outbox"]
    [layers] = outbox.parts
    [(ref, body)] = layers.command_outbox.rows
    assert (ref.workspace_id, ref.chart_id, ref.layer_id) == (
        row["workspace_id"], "SPY:5min", body["id"],
    )
    assert h.ended["outbox_report"].startswith(f"Published chart layer {body['id']} ")
    assert [e["layer_id"] for e in h.ended["outbox_layers"]] == [body["id"]]
    assert outbox.report([False]).startswith(f"Chart layer {body['id']!r} NOT published")
    assert [c for c in h.order() if c in ("finalize", "event", "discard")] == [
        "finalize", "event", "discard",
    ]
    assert writer.call_args.args[0]["payload"]["op"] == "add"


@finance
@pytest.mark.asyncio
async def test_a_settle_routes_the_outbox_by_kind_as_the_call_would(writer):
    """The settle splits the outbox as a call does: a layer written with its
    kind reaches finance's taker as one chartkit wrote naming none does, and a
    record nothing takes is named in the report the notice carries."""
    import json

    row = _row("bg-00000000000a")
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        writer.side_effect = lambda _: h.calls.event()
        # A second layer, as chartkit writes it, naming no kind.
        untyped = json.dumps({**json.loads(_layer_line()), "id": "spy-orb-2"})
        h.outbox = Outbox((json.dumps({"kind": "zz"}), _typed_layer_line(), untyped))
        assert await _pass(h, [row]) == 1
    [layers] = h.calls.finalize.call_args.kwargs["outbox"].parts
    assert len(layers.command_outbox.rows) == 2
    [first, _] = [e["layer_id"] for e in h.ended["outbox_layers"]]
    assert h.ended["outbox_report"].startswith(f"Published chart layer {first} ")
    assert h.ended["outbox_report"].endswith(
        "\n\n1 record of kind 'zz' NOT published: nothing here takes that kind."
    )
    assert [c for c in h.order() if c in ("finalize", "event")] == ["finalize", "event", "event"]


class _Cards:
    """A pack's staging that stores rows and streams them, with no entries
    for the command's caption."""

    label = "cards"
    entries = None

    def __init__(
        self,
        emitted: list,
        *,
        store_fails: bool = False,
        prepare_fails: bool = False,
        swallows: bool = False,
        emit_fails: bool = False,
        name: str = "cards",
    ):
        self.emitted, self.store_fails, self.prepare_fails = emitted, store_fails, prepare_fails
        self.swallows, self.emit_fails, self.name = swallows, emit_fails, name
        self.report = f"{name.capitalize()} stored."
        self.unsaved_report = f"{name.capitalize()} NOT stored."

    async def prepare(self):
        if self.prepare_fails:
            raise RuntimeError("encode broke")

        async def store(conn):
            if self.store_fails:
                raise RuntimeError("store down")
            if self.swallows:
                # A database error caught and not raised: the transaction
                # is left failed.
                from psycopg.pq import TransactionStatus

                conn.info.transaction_status = TransactionStatus.INERROR

        return store

    def emit(self) -> None:
        if self.emit_fails:
            raise RuntimeError("stream down")
        self.emitted.append(self.name)


class _CardTaker:
    def __init__(self, staged) -> None:
        self.staged = staged

    async def stage(self, outbox, workspace_id):
        return self.staged


def _deploy_cards(deploy, staged) -> None:
    from src.packs import Pack, ServerPart

    taker = _CardTaker(staged)
    deploy("cards", on_disk=[Pack(name="cards", server=ServerPart(
        command_outbox=lambda: {"card": taker},
    ))])


@pytest.mark.asyncio
@pytest.mark.parametrize(("store_fails", "emitted"), [(False, ["cards"]), (True, [])])
async def test_a_packs_stored_records_stream_once_the_finalize_won_unless_its_store_failed(
    deploy, store_fails, emitted
):
    """Streaming follows the store, not the caption's entries: a pack whose
    records have no card still streams them once they are stored."""
    seen: list = []
    _deploy_cards(deploy, _Cards(seen, store_fails=store_fails))
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        h.store = True
        h.outbox = Outbox(('{"kind":"card"}',))
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    assert seen == emitted
    assert h.ended["outbox_report"] == ("Cards NOT stored." if store_fails else "Cards stored.")


@pytest.mark.asyncio
async def test_a_settle_that_loses_its_finalize_streams_no_packs_records(deploy):
    seen: list = []
    _deploy_cards(deploy, _Cards(seen))
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        h.store, h.finalize_wins = True, False
        h.outbox = Outbox(('{"kind":"card"}',))
        await _pass(h, [_row("bg-00000000000a")])
    assert seen == []


def _deploy_two(deploy, cards, notes) -> None:
    """Two packs, each taking a kind of its own."""
    from src.packs import Pack, ServerPart

    takers = {"card": _CardTaker(cards), "note": _CardTaker(notes)}
    deploy("cards", "notes", on_disk=[
        Pack(name="cards", server=ServerPart(command_outbox=lambda: {"card": takers["card"]})),
        Pack(name="notes", server=ServerPart(command_outbox=lambda: {"note": takers["note"]})),
    ])


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["prepare_fails", "store_fails", "swallows"])
async def test_one_packs_failed_records_leave_the_others_stored_and_streamed(deploy, failure):
    """Each part is prepared on its own and stored in a savepoint of its own:
    one whose prepare raises, whose store raises, or whose store returns
    with the transaction failed is reported unsaved and streams nothing,
    and the other pack's records are stored and streamed with the end."""
    seen: list = []
    _deploy_two(deploy, _Cards(seen, **{failure: True}), _Cards(seen, name="notes"))
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        h.store = True
        h.outbox = Outbox(('{"kind":"card"}', '{"kind":"note"}'))
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    assert h.ended["outbox_report"] == "Cards NOT stored.\n\nNotes stored."
    assert seen == ["notes"]


@pytest.mark.asyncio
async def test_a_packs_stream_that_raises_after_the_commit_costs_its_own_stream_alone(deploy):
    """The end has committed by the time anything streams: one pack's emit
    that raises neither fails the settle nor holds back the next pack's."""
    seen: list = []
    _deploy_two(deploy, _Cards(seen, emit_fails=True), _Cards(seen, name="notes"))
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        h.store = True
        h.outbox = Outbox(('{"kind":"card"}', '{"kind":"note"}'))
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    assert h.ended["outbox_report"] == "Cards stored.\n\nNotes stored."
    assert seen == ["notes"]
    h.calls.discard.assert_called_once()


@finance
@pytest.mark.asyncio
async def test_a_pack_whose_prepare_raises_costs_only_its_own_records(deploy, writer):
    """One pack's prepare that keeps raising cannot hold the command's end:
    its records are reported unsaved, and finance's layers are stored and
    streamed with the end."""
    from src.packs import Pack, ServerPart, available_packs

    seen: list = []
    taker = _CardTaker(_Cards(seen, prepare_fails=True))
    deploy("finance", "cards", on_disk=[
        available_packs()["finance"],
        Pack(name="cards", server=ServerPart(command_outbox=lambda: {"card": taker})),
    ])
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h, patch(
        "src.packs.finance.database.chart_annotation.insert_layers",
        new=AsyncMock(),
    ):
        writer.side_effect = lambda _: h.calls.event()
        h.store = True
        h.outbox = Outbox(('{"kind":"card"}', _typed_layer_line()))
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    assert h.ended["outbox_report"].startswith("Cards NOT stored.\n\nPublished chart layer ")
    assert [e["layer_id"] for e in h.ended["outbox_layers"]]
    assert seen == []
    assert "event" in h.order()


@finance
@pytest.mark.asyncio
async def test_a_pack_whose_store_fails_costs_only_its_own_records(deploy, writer):
    """Each part stores in a savepoint of its own: one whose store fails is
    reported unsaved and streams nothing, and finance's layers beside it are
    stored, kept for the caption and streamed."""
    from src.packs import Pack, ServerPart, available_packs

    seen: list = []
    taker = _CardTaker(_Cards(seen, store_fails=True))
    deploy("finance", "cards", on_disk=[
        available_packs()["finance"],
        Pack(name="cards", server=ServerPart(command_outbox=lambda: {"card": taker})),
    ])
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h, patch(
        "src.packs.finance.database.chart_annotation.insert_layers", new=AsyncMock(),
    ) as insert:
        writer.side_effect = lambda _: h.calls.event()
        h.store = True
        h.outbox = Outbox((_typed_layer_line(), '{"kind":"card"}'))
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    insert.assert_awaited_once()
    assert h.ended["outbox_report"].startswith("Published chart layer ")
    assert h.ended["outbox_report"].endswith("\n\nCards NOT stored.")
    assert [e["layer_id"] for e in h.ended["outbox_layers"]]
    assert seen == [] and "event" in h.order()


@finance
@pytest.mark.asyncio
async def test_a_settle_that_loses_its_finalize_stores_and_streams_nothing(writer):
    """A stopper and the watcher racing, or a retry of a settle that already
    committed: the finalize that finds the row ended stores nothing (it is
    the one place layers are stored), and nothing streams."""
    row = _row("bg-00000000000a")
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h:
        h.finalize_wins = False
        h.outbox = Outbox((_layer_line(),))
        await _pass(h, [row])
    assert h.calls.finalize.call_args.kwargs["outbox"].parts[0].command_outbox.rows
    writer.assert_not_called()


def test_a_settled_rows_published_layers_reach_its_command_report():
    from datetime import datetime

    from src.server.services.commands.notice import command_report

    row = {
        "command_id": "bg-00000000000a", "tool": "Bash", "description": None,
        "status": "completed", "failure_reason": None, "tool_call_id": "toolu_1",
        "outbox_layers": [_ENTRY], "ended_at": datetime(2026, 1, 1),
    }
    assert command_report(row).chart_layers == [_ENTRY]


@finance
@pytest.mark.asyncio
async def test_staging_is_total_so_a_broken_outbox_still_ends_the_command(writer):
    """``stage_outbox`` never raises: the read-back says it failed, and the
    command's end is still recorded."""
    row = _row("bg-00000000000a")
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h, patch(
        "src.tools.chart_annotation.layers._stage", side_effect=RuntimeError("bug"),
    ):
        h.outbox = Outbox(('{"id":"x"}',))
        assert await _pass(h, [row]) == 1
    outbox = h.calls.finalize.call_args.kwargs["outbox"]
    assert h.ended["outbox_report"] == (
        "Chart layers NOT published: they could not be processed. "
        "Publish them again in a moment."
    )
    assert not outbox.parts[0].command_outbox.rows and h.ended["outbox_layers"] is None
    writer.assert_not_called()


@pytest.mark.asyncio
async def test_a_job_that_wrote_nothing_publishes_nothing():
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0)}) as h, patch(
        "src.tools.chart_annotation.layers._stage"
    ) as stage:
        assert await _pass(h, [_row("bg-00000000000a")]) == 1
    stage.assert_not_called()
    assert h.calls.finalize.call_args.kwargs["outbox"] is None


@pytest.mark.asyncio
async def test_no_trace_is_read_when_the_end_reports_nothing():
    """The one end read still asks for the trace only when the end is reported."""
    row = _row("bg-00000000000a", stopped_by="agent")
    with _Harness(_computer(), {"bg-00000000000a": _state(exit_code=0, tail="x")}) as h:
        await _pass(h, [row])
    outcome = h.outcomes()["bg-00000000000a"]
    for c in h.read_end.await_args_list:
        assert c.kwargs["trace"] is (outcome.report != "none")


@pytest.mark.asyncio
async def test_a_pass_sets_the_next_check_only_for_the_computers_it_reached():
    """A claim holds its rows past one computer's budget, so a computer that
    does not answer is dialed by one worker per lease, not by every worker."""
    lease = NOW + timedelta(seconds=w.CLAIM_LEASE_S)
    reached = _row("bg-00000000000a", next_check_at=lease)
    dark = {**_row("bg-00000000000b", next_check_at=lease), "computer_id": "dark"}

    async def check_computer(self, computer_id, rows, coverage, now, holdable):
        if computer_id == "dark":
            raise TimeoutError("connect")
        return 0

    scheduled = AsyncMock()
    with patch.object(w.CommandWatcher, "_check_computer", check_computer), patch.object(
        w.cr_db, "thread_coverage", new=AsyncMock(return_value={})
    ), patch.object(w.cr_db, "schedule_next_check", new=scheduled):
        await w.CommandWatcher().check([reached, dark])

    scheduled.assert_awaited_once_with([("bg-00000000000a", lease)], w.CHECK_INTERVAL_S)
    assert w.CLAIM_LEASE_S > w._CLAIM_BUDGET_S


@pytest.mark.asyncio
async def test_a_claim_with_more_slow_computers_than_slots_ends_inside_its_budget():
    """The wait for a slot counts against the claim's budget, so the pass
    ends before another worker's claim can take the same rows."""
    rows = [{**_row(f"bg-00000000{i:04d}"), "computer_id": f"c{i}"} for i in range(20)]

    async def check_computer(self, computer_id, rows, coverage, now, holdable):
        await asyncio.sleep(3600)

    loop = asyncio.get_running_loop()
    with patch.object(w.CommandWatcher, "_check_computer", check_computer), patch.object(
        w.cr_db, "thread_coverage", new=AsyncMock(return_value={})
    ), patch.object(w.cr_db, "schedule_next_check", new=AsyncMock()), patch.object(
        w, "_CLAIM_BUDGET_S", 0.2
    ):
        started = loop.time()
        assert await w.CommandWatcher().check(rows) == 0
    assert loop.time() - started < 0.4


@pytest.mark.asyncio
async def test_an_exit_137_counts_against_its_sandbox_and_a_vanished_job_does_not():
    """As an inline result's 137 does; the count rides the finalize, so only
    the move that ends the row makes it."""
    killed, gone = _row("bg-00000000000a"), _row("bg-00000000000b")
    states = {
        "bg-00000000000a": _state(exit_code=137, tail="Killed\n"),
        "bg-00000000000b": _state(vanished=True),
    }
    with _Harness(_computer(), states) as h:
        assert await _pass(h, [killed, gone]) == 2

    by_id = {c.args[0]: c for c in h.calls.finalize.call_args_list}
    assert by_id["bg-00000000000a"].kwargs["oom_kill_on"] == ("docker", "sbx-1")
    assert by_id["bg-00000000000a"].args[1] == Outcome("failed", "exit", 137)
    assert by_id["bg-00000000000b"].args[1] == Outcome("failed", "vanished")
    assert by_id["bg-00000000000b"].kwargs["oom_kill_on"] is None


@pytest.mark.asyncio
async def test_a_command_past_the_hour_is_marked_then_stopped_and_held_for_the_next_turn():
    late = _row(handed_off_at=NOW - timedelta(hours=2))
    with _Harness(_computer(), {late["command_id"]: _state()}) as h:
        await _pass(h, [late], coverage=settle.Coverage(last_end=NOW - timedelta(hours=2)))

    # The mark first: a watcher that dies after its kill leaves a row the
    # next claim finishes as past the hour, not as a user's stop.
    assert h.order()[:4] == ["read", "request_stop", "end_jobs", "read"]
    # Only over the row as read, so it never turns a user's stop into a notice.
    h.calls.request_stop.assert_called_once_with(late["command_id"], AFTER_TURN_LIMIT, over=late)
    h.calls.finalize.assert_called_once_with(
        late["command_id"], Outcome("failed", "after_turn_limit"), tail="end",
        trace=[{"tool": "t"}], outbox=None, oom_kill_on=None,
    )
    assert h.judged[late["command_id"]]["stopped_by"] == AFTER_TURN_LIMIT


@pytest.mark.asyncio
async def test_a_turn_started_since_the_pass_read_its_thread_keeps_a_command_past_the_hour():
    """The pass reads coverage once, before the computers' execs; the hour's
    stop, the one end nobody asked for, is judged again on a fresh read."""
    late = _row(handed_off_at=NOW - timedelta(hours=2))
    with _Harness(_computer(), {late["command_id"]: _state()}) as h:
        h.fresh_coverage = {THREAD: {"live": True}}
        assert await _pass(h, [late], coverage=settle.Coverage(last_end=NOW - timedelta(hours=2))) == 0
    h.calls.request_stop.assert_not_called()
    h.calls.finalize.assert_not_called()


@pytest.mark.asyncio
async def test_an_always_on_computer_keeps_a_command_past_the_hour():
    late = _row(handed_off_at=NOW - timedelta(hours=2))
    with _Harness(_computer(is_always_on=True), {late["command_id"]: _state()}, window=None) as h:
        assert await _pass(h, [late], coverage=settle.Coverage(last_end=NOW - timedelta(hours=2))) == 0
    h.calls.finalize.assert_not_called()
    h.manager.keep_computer_alive.assert_not_called()


@pytest.mark.asyncio
async def test_an_own_machine_stopped_while_asleep_has_its_commands_read_from_the_machine():
    """The stop never reached the machine, so its commands ran on: one still
    running is watched past any hour, and the ends report at the thread's
    next turn rather than starting the computer its owner stopped."""
    run = _row("bg-00000000000a", handed_off_at=NOW - timedelta(hours=3))
    done, vanished = _row("bg-00000000000b"), _row("bg-00000000000c")
    states = {
        "bg-00000000000a": _state(),
        "bg-00000000000b": _state(exit_code=0, tail="done\n"),
        "bg-00000000000c": _state(vanished=True),
    }
    machine = _computer(kind="ssh", status="stopped", stopped_at=NOW - timedelta(hours=2))
    with _Harness(machine, states, window=None, machine_runs=True) as h:
        assert await _pass(h, [run, done, vanished], coverage=settle.Coverage()) == 2
    assert h.outcomes() == {
        "bg-00000000000b": Outcome("completed", exit_code=0, up=False),
        "bg-00000000000c": Outcome("failed", "vanished", up=False),
    }
    h.calls.request_stop.assert_not_called()
    h.calls.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_an_own_machine_that_says_its_computer_stopped_ends_the_commands_as_lost():
    """A stop the machine answered, or a reboot, ended them."""
    row = _row()
    machine = _computer(kind="ssh", status="stopped", stopped_at=NOW - timedelta(minutes=1))
    with _Harness(machine, {}, window=None) as h:
        await _pass(h, [row])
    assert h.outcomes() == {row["command_id"]: Outcome("failed", "lost", up=False)}
    h.read.assert_not_called()


@pytest.mark.asyncio
async def test_an_away_machines_commands_are_looked_at_again_quietly_without_a_dial():
    lease = NOW + timedelta(seconds=w.CLAIM_LEASE_S)
    reached = _row("bg-00000000000a", next_check_at=lease)
    asleep = {**_row("bg-00000000000b", next_check_at=lease), "computer_id": "away"}

    async def check_computer(self, computer_id, rows, coverage, now, holdable):
        if computer_id == "away":
            return w._StillAway(w.AWAY_RECHECK_S)
        return 0

    scheduled, away = AsyncMock(), AsyncMock()
    with (
        patch.object(w.CommandWatcher, "_check_computer", check_computer),
        patch.object(w.cr_db, "thread_coverage", new=AsyncMock(return_value={})),
        patch.object(w.cr_db, "schedule_next_check", new=scheduled),
        patch.object(w.cr_db, "schedule_away_check", new=away),
        patch.object(w.logger, "warning") as warned,
    ):
        await w.CommandWatcher().check([reached, asleep])

    assert scheduled.await_args_list == [call([("bg-00000000000a", lease)], w.CHECK_INTERVAL_S)]
    assert away.await_args_list == [call([("bg-00000000000b", lease)], w.AWAY_RECHECK_S)]
    warned.assert_not_called()


def _dial_unanswered():
    """A direct dial the machine did not answer, as the runtime raises it."""
    from harness.core.sandbox.providers.ssh_errors import SSHConnectError
    from harness.core.sandbox.runtime import SandboxTransientError

    try:
        raise SSHConnectError("timeout", "mini did not answer within 10 seconds.")
    except SSHConnectError as e:
        try:
            raise SandboxTransientError(str(e)) from e
        except SandboxTransientError as wrapped:
            return wrapped


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unanswered", "status", "away_for", "recheck_s"),
    [
        (w.ComputerAway("its machine is not connected"), "running", None, w.AWAY_RECHECK_S),
        (w.ComputerAway("its machine is not connected"), "stopped", timedelta(days=6), w.AWAY_RECHECK_S),
        (_dial_unanswered(), "running", timedelta(days=6), w.DIAL_RECHECK_S),
        (_dial_unanswered(), "stopped", timedelta(hours=20), w.DIAL_RECHECK_S),
    ],
    ids=["tunnel-down", "tunnel-down-a-while", "dial-a-while", "stopped-dial-a-while"],
)
async def test_an_away_machines_commands_wait_for_it_until_their_limit(
    unanswered, status, away_for, recheck_s
):
    """Asleep or offline is how a user's own machine spends much of its time:
    its commands are looked at again later, a dialed one less often."""
    row = _row(away_since=None if away_for is None else NOW - away_for)
    machine = _computer(kind="ssh", status=status, stopped_at=NOW - timedelta(days=9))
    with _Harness(machine, {}, window=None, unanswered=unanswered) as h:
        assert await _pass(h, [row]) == w._StillAway(recheck_s)
    h.calls.finalize.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unanswered", "status", "away_for"),
    [
        (w.ComputerAway("its machine is not connected"), "running", timedelta(days=7)),
        (_dial_unanswered(), "running", timedelta(days=8)),
        (_dial_unanswered(), "stopped", timedelta(days=1)),
    ],
    ids=["tunnel-down", "dial", "stopped-dial"],
)
async def test_a_machine_that_never_comes_back_has_its_commands_settled_as_lost(
    unanswered, status, away_for
):
    """Looked at forever otherwise: a week away (as long as a command's
    notice is kept), or a day of unanswered dials for a computer its owner
    stopped, settles them as on a computer that is gone."""
    row = _row(away_since=NOW - away_for)
    machine = _computer(kind="ssh", status=status, stopped_at=NOW - timedelta(days=9))
    with _Harness(machine, {}, window=None, unanswered=unanswered) as h:
        assert await _pass(h, [row]) == 1
    assert h.outcomes() == {row["command_id"]: Outcome("failed", "lost", up=False)}


@pytest.mark.asyncio
async def test_the_tunnel_gateway_down_is_not_the_machine_away():
    """Ours to fix, and no reason to give the machine's commands up."""
    from harness.core.sandbox.providers.ssh_errors import SSHConnectError

    row = _row(away_since=NOW - timedelta(days=30))
    gateway = SSHConnectError("gateway_unreachable", "The tunnel is not answering.")
    with _Harness(_computer(kind="ssh"), {}, window=None, unanswered=gateway) as h:
        with pytest.raises(SSHConnectError):
            await _pass(h, [row])
    h.calls.finalize.assert_not_called()


@pytest.mark.asyncio
async def test_the_stops_a_pass_finishes_end_their_jobs_in_one_exec_as_their_marks_say():
    """A stop left half done and the hour's stop alike: one exec ends every
    job on the computer, and each row ends as its own mark says."""
    user = _row("bg-00000000000a", stopped_by="user")
    archived = _row("bg-00000000000b", stopped_by="archive")
    late = _row("bg-00000000000c", handed_off_at=NOW - timedelta(hours=2))
    states = {r["command_id"]: _state() for r in (user, archived, late)}
    with _Harness(_computer(), states) as h:
        assert await _pass(h, [user, archived, late], coverage=settle.Coverage()) == 3
    h.calls.end_jobs.assert_called_once_with(
        ["bg-00000000000a", "bg-00000000000b", "bg-00000000000c"], mark=True
    )
    assert h.outcomes() == {
        "bg-00000000000a": Outcome("stopped", stopped_by="user"),
        "bg-00000000000b": Outcome("stopped", stopped_by="archive"),
        "bg-00000000000c": Outcome("failed", "after_turn_limit"),
    }


@pytest.mark.asyncio
async def test_a_kill_with_no_mark_settles_stopped_only_over_the_row_as_read():
    """A stopper marks the row before it kills, and the finalize is guarded
    on the row as read: a mark written since wins, and nothing is told."""
    row = _row()
    with _Harness(_computer(), {row["command_id"]: _state(vanished=True, stopped=True)}) as h:
        assert await _pass(h, [row]) == 1
    assert h.outcomes() == {row["command_id"]: Outcome("stopped")}
    assert h.judged[row["command_id"]]["stopped_by"] is None
    h.calls.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_a_stopped_computers_commands_finalize_without_a_read():
    covered = _row("bg-00000000000a")
    late = _row("bg-00000000000b", handed_off_at=NOW - timedelta(hours=3))
    marked = _row("bg-00000000000c", stopped_by="user")
    computer = _computer(status="stopped", stopped_at=NOW - timedelta(minutes=1))
    with _Harness(computer, {}) as h:
        await _pass(h, [covered, late, marked], coverage=settle.Coverage(last_end=NOW - timedelta(hours=3)))
    # Both at the thread's next turn: a turn of its own would start the
    # computer again only to say the command is gone.
    assert h.outcomes() == {
        "bg-00000000000a": Outcome("failed", "lost", up=False),
        "bg-00000000000b": Outcome("failed", "after_turn_limit", up=False),
        "bg-00000000000c": Outcome("stopped", stopped_by="user"),
    }
    h.read.assert_not_called()
    h.calls.end_jobs.assert_not_called()
    h.calls.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_coverage_is_judged_when_the_computer_stopped_not_when_the_watcher_noticed():
    # Stopped inside the hour; the watcher only sees it after the hour ran out.
    row = _row(handed_off_at=NOW - timedelta(hours=2))
    computer = _computer(status="stopped", stopped_at=NOW - timedelta(minutes=70))
    with _Harness(computer, {}) as h:
        await _pass(h, [row], coverage=settle.Coverage())
    assert h.outcomes() == {row["command_id"]: Outcome("failed", "lost", up=False)}


@pytest.mark.parametrize("status", ["creating", "starting", "stopping"])
@pytest.mark.asyncio
async def test_a_computer_between_states_leaves_its_commands_and_stop_marks_for_the_next_pass(status):
    running = _row("bg-00000000000a")
    marked = _row("bg-00000000000b", stopped_by="user")
    with _Harness(_computer(status=status), {}) as h:
        assert await _pass(h, [running, marked]) == 0
    h.calls.finalize.assert_not_called()
    h.calls.end_jobs.assert_not_called()
    h.read.assert_not_called()


_HEARTBEAT = "src.server.services.path_lock_coordination.computer_stop_heartbeat_present"


@pytest.mark.parametrize(
    ("status", "heartbeat"),
    [("creating", None), ("starting", None), ("stopping", False), ("stopping", None)],
)
@pytest.mark.asyncio
async def test_a_computer_stuck_between_states_settles_its_commands_as_gone(status, heartbeat):
    running = _row("bg-00000000000a")
    marked = _row("bg-00000000000b", stopped_by="user")
    stuck = _computer(status=status, updated_at=NOW - w._STUCK_BETWEEN - timedelta(minutes=1))
    with _Harness(stuck, {}) as h, patch(_HEARTBEAT, new=AsyncMock(return_value=heartbeat)):
        assert await _pass(h, [running, marked]) == 2
    assert h.outcomes() == {
        "bg-00000000000a": Outcome("failed", "lost", up=False),
        "bg-00000000000b": Outcome("stopped", stopped_by="user"),
    }
    h.calls.finalize.assert_any_call(
        "bg-00000000000b", Outcome("stopped", stopped_by="user"), tail=None, trace=None,
        outbox=None, oom_kill_on=None,
    )
    h.read.assert_not_called()


@pytest.mark.parametrize(
    ("status", "age", "heartbeat"),
    [
        ("stopping", timedelta(minutes=5), False),
        # A stop still backing up after the threshold holds its heartbeat.
        ("stopping", timedelta(hours=3), True),
    ],
)
@pytest.mark.asyncio
async def test_a_slow_stop_still_holds_its_commands(status, age, heartbeat):
    computer = _computer(status=status, updated_at=NOW - age)
    with _Harness(computer, {}) as h, patch(_HEARTBEAT, new=AsyncMock(return_value=heartbeat)):
        assert await _pass(h, [_row()]) == 0
    h.calls.finalize.assert_not_called()


@pytest.mark.asyncio
async def test_a_job_lost_to_a_stop_that_began_after_the_read_waits_for_the_next_pass():
    """The stop moves the row first, so a fresh read sees it; a report now
    would open a turn that starts the computer again."""
    row = _row()
    with _Harness(_computer(), {row["command_id"]: _state(vanished=True)}) as h:
        with patch(
            "src.server.database.computer.get_computer",
            new=AsyncMock(side_effect=[_computer(), _computer(status="stopping")]),
        ):
            assert await _pass(h, [row]) == 0
    h.calls.finalize.assert_not_called()
    h.calls.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_a_job_ended_by_a_stop_that_began_after_the_read_reports_at_the_next_turn():
    """E2B's stop signals before it kills, so the job writes an exit: the end
    is kept, but a report now would open a turn that starts the computer again."""
    row = _row()
    with _Harness(_computer(), {row["command_id"]: _state(exit_code=143)}) as h:
        with patch(
            "src.server.database.computer.get_computer",
            new=AsyncMock(side_effect=[_computer(), _computer(status="stopping")]),
        ):
            assert await _pass(h, [row]) == 1
    h.calls.finalize.assert_called_once_with(
        row["command_id"], Outcome("failed", "exit", 143, up=False), tail="",
        trace=[{"tool": "t"}], outbox=None, oom_kill_on=None,
    )
    h.calls.nudge.assert_not_called()


@pytest.mark.asyncio
async def test_a_covered_command_keeps_its_computer_up_when_the_sweep_would_stop_it_first():
    row = _row()
    near = IdleWindow(NOW + timedelta(minutes=2), TIMEOUT_S)
    with _Harness(_computer(), {row["command_id"]: _state()}, window=near) as h:
        await _pass(h, [row], coverage=settle.Coverage(live=True))
    # One stamp for the computer, whatever workspaces its commands are in.
    h.manager.keep_computer_alive.assert_awaited_once_with(
        _computer(), "sbx-1", runtime=h.runtime
    )


@pytest.mark.asyncio
async def test_a_command_just_handed_off_keeps_its_computer_up_only_from_its_first_review():
    """Its hand-off's own pass reads commands that end within seconds, and a
    stamp for each would keep a computer an automation used up as long as one a
    person did. The review an interval on stamps for one still running."""
    row = _row(handed_off_at=NOW - timedelta(seconds=1))
    near = IdleWindow(NOW + timedelta(minutes=2), TIMEOUT_S)
    holdable: dict = {}
    with _Harness(_computer(), {row["command_id"]: _state()}, window=near) as h:
        await _pass(h, [row], coverage=settle.Coverage(live=True), holdable=holdable)
    h.manager.keep_computer_alive.assert_not_awaited()
    assert holdable[COMPUTER].review_by == NOW + timedelta(seconds=w.CHECK_INTERVAL_S)


# --- when a pass runs --------------------------------------------------------


@pytest.mark.asyncio
async def test_a_hand_off_brings_a_pass_now_and_one_more_for_those_during_it():
    """A command that ends before the next interval's pass is noticed late
    unless its hand-off starts one. Those handed off while a pass runs may
    have missed its claim, so together they bring one more."""
    from src.server.agent_runtime.host import HOST

    gate, passes = asyncio.Event(), []

    async def sweep(*, handed_off):
        passes.append(handed_off)
        await gate.wait()
        return 0

    async def passed(count):
        async with asyncio.timeout(1):
            while len(passes) < count:
                await asyncio.sleep(0)

    watcher = w.CommandWatcher()
    with (
        patch.object(w.CommandWatcher, "_instance", watcher),
        patch.object(watcher, "sweep_once", new=sweep),
        patch(
            "src.server.database.runs.command_runs.record_handoff",
            new=AsyncMock(return_value={"command_id": "bg-000000000001"}),
        ),
    ):
        watcher.start()
        try:
            await asyncio.sleep(0.01)
            assert passes == []
            await HOST.commands.record_handoff(command_id="bg-000000000001")
            await passed(1)
            for _ in range(5):
                await HOST.commands.record_handoff(command_id="bg-000000000001")
            assert len(passes) == 1
            gate.set()
            await passed(2)
            await asyncio.sleep(0.01)
            assert passes == [True, True]
        finally:
            await watcher.stop()


@pytest.mark.asyncio
async def test_hand_offs_never_put_off_the_intervals_own_pass():
    """Other commands wait for it, and a computer too slow for a hand-off's
    short pass is read by no other."""
    kinds = []

    async def sweep(*, handed_off):
        kinds.append(handed_off)
        return 0

    watcher = w.CommandWatcher(interval=0.2)
    with patch.object(watcher, "sweep_once", new=sweep), patch.object(w, "_JITTER_S", 0.0):
        watcher.start()
        try:
            async with asyncio.timeout(2):
                while False not in kinds:
                    watcher.nudge()
                    await asyncio.sleep(0.02)
        finally:
            await watcher.stop()
    assert 3 <= len(kinds) <= 12


@pytest.mark.parametrize("handed_off", [False, True])
@pytest.mark.asyncio
async def test_a_hand_offs_own_pass_claims_only_new_commands_under_a_short_lease(handed_off):
    """A worker that dies in it leaves the row to the others about as soon as
    if none had claimed it yet. One it was too short for is no longer new when
    its lease ends, so hand-offs coming in a row leave it to an interval's
    pass."""
    watcher = w.CommandWatcher()
    claim = AsyncMock(return_value=[{"command_id": "bg-000000000001"}])
    with (
        patch("src.server.services.workspace_manager.WorkspaceManager.current"),
        patch.object(w, "take_owed", new=AsyncMock()),
        patch.object(w.cr_db, "claim_due", new=claim),
        patch.object(watcher, "check", new=AsyncMock(return_value=0)) as check,
    ):
        before = asyncio.get_running_loop().time()
        await watcher.sweep_once(handed_off=handed_off)
    lease_s, deadline = claim.await_args.kwargs["interval_s"], check.await_args.args[1]
    assert lease_s == (w.YOUNG_LEASE_S if handed_off else w.CLAIM_LEASE_S)
    assert deadline < before + lease_s
    within_s = claim.await_args.kwargs["handed_off_within_s"]
    assert within_s < lease_s if handed_off else within_s is None


@pytest.mark.asyncio
async def test_a_stop_ends_the_wait_between_passes_without_another_pass():
    watcher = w.CommandWatcher()
    with patch.object(watcher, "sweep_once", new=AsyncMock()) as sweep:
        watcher.start()
        await asyncio.sleep(0)
        await asyncio.wait_for(watcher.stop(), timeout=1)
    sweep.assert_not_awaited()
