"""What a running call, or a background command, has printed so far: the right
job's log tail, redacted, and refused to a caller who may not see
the thread; a read that fails is 503, never an empty output."""

import asyncio
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import JobState
from src.server.services.commands import output
from src.server.services.job_progress import registry
from src.server.utils import secret_redactor
from tests.conftest import create_test_app
from tests.unit.server.access_stub import owned_thread

THREAD_ID = "11111111-1111-1111-1111-111111111111"
CALLER = "test-user-123"  # create_test_app's auth override
COMPUTER = {"computer_id": "c1", "user_id": "computer-owner"}


@pytest_asyncio.fixture
async def client():
    from src.server.app.threads import router as threads_router

    app = create_test_app(threads_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _ref(command_id):
    return {
        "command_id": command_id,
        "state_dir": f"/jobs/{command_id}",
        "log_path": f"/logs/{command_id}.log",
        "trace_path": f"/jobs/{command_id}/trace",
        "log_relpath": f"{command_id}.log",
    }


def _followed(command_id, *, call="call_0", agent="main", at=100.0):
    return registry.Followed(
        JobAddress(
            command_id=command_id,
            computer_id="c1",
            job_ref=_ref(command_id),
            thread_id=THREAD_ID,
            tool_call_id=call,
            agent=agent,
        ),
        at,
    )


@asynccontextmanager
async def _computer(tails, *, up=True, secrets=None, handed_off=()):
    """A computer whose jobs' logs end in ``tails``, those ``handed_off`` with a
    row of their own; yields the read's mock."""

    @asynccontextmanager
    async def runtime(_computer):
        yield MagicMock() if up else None

    async def states(_exec, refs, *, tail_bytes):
        return {
            r.command_id: JobState(found=True, exit_code=None, vanished=False, tail=tails[r.command_id])
            for r in refs
        }

    async def vault(user_id):
        return (secrets or {}).get(user_id, {})

    async def command_row(_thread_id, command_id):
        return {"command_id": command_id} if command_id in handed_off else None

    read = AsyncMock(side_effect=states)
    with (
        patch.object(output, "get_computer", new=AsyncMock(return_value=COMPUTER)),
        patch.object(output, "computer_jobs_runtime", new=runtime),
        patch.object(output.jobs, "read_job_states", new=read),
        patch.object(secret_redactor, "get_vault_secrets_for_redaction", new=vault),
        patch.object(output.cr_db, "get_thread_command", new=command_row),
    ):
        yield read


def _registry(*followed):
    return patch.object(registry, "thread_jobs", new=AsyncMock(return_value=list(followed)))


@contextmanager
def _left(job, *, thread_began=50.0):
    """A cancelled call's job, kept in a thread that began at ``thread_began``;
    yields the registry read's mock."""
    began = {"created_at": datetime.fromtimestamp(thread_began, timezone.utc)}
    with (
        patch.object(registry, "unanswered_job", new=AsyncMock(return_value=job)) as kept,
        patch.object(output, "get_thread_auth_meta", new=AsyncMock(return_value=began)),
    ):
        yield kept


async def _call_output(client, **params):
    return await client.get(
        f"/api/v1/threads/{THREAD_ID}/call-output", params={"tool_call_id": "call_0", **params}
    )


@pytest.mark.asyncio
async def test_a_running_call_reads_the_newest_job_of_its_id_in_its_lane(client):
    followed = [
        _followed("bg-old", at=100.0),
        _followed("bg-new", at=200.0),
        _followed("bg-sub", agent="task:abc", at=300.0),
    ]
    tails = {"bg-old": "old\n", "bg-new": "new\n", "bg-sub": "sub\n"}
    with owned_thread(CALLER), _registry(*followed), patch.object(output.time, "time", return_value=212.5):
        async with _computer(tails):
            main = await _call_output(client)
            sub = await _call_output(client, agent="task:abc")
    assert main.json() == {"running": True, "output": "new\n", "truncated": False, "elapsed_s": 12.5}
    assert sub.json()["output"] == "sub\n"


@pytest.mark.asyncio
async def test_a_call_with_no_job_reads_as_not_running(client):
    with owned_thread(CALLER), _registry():
        r = await _call_output(client)
    assert r.status_code == 200
    assert (r.json()["running"], r.json()["output"]) == (False, "")


@pytest.mark.asyncio
async def test_a_call_whose_id_an_earlier_command_had_never_reads_that_commands_log(client):
    # A provider that numbers calls afresh each turn: the earlier call's job is
    # still running in the background, and this call has yet to launch its own.
    with owned_thread(CALLER), _registry(_followed("bg-earlier")):
        async with _computer({"bg-earlier": "earlier\n"}, handed_off={"bg-earlier"}) as read:
            r = await _call_output(client)
    assert (r.json()["running"], r.json()["output"]) == (False, "")
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_call_over_with_no_result_reads_what_its_stopped_command_left(client):
    stopped = _followed("bg-stopped")
    secrets = {CALLER: {"API_KEY": "my-secret-value"}}
    with owned_thread(CALLER), _registry(), _left(stopped) as left:
        async with _computer({"bg-stopped": "row 1 my-secret-value\n"}, secrets=secrets):
            ended = await _call_output(client, ended="true")
            left.assert_awaited_once_with(THREAD_ID, "main:call_0")
            # One still waiting may have an earlier, stopped call's id.
            waiting = await _call_output(client)
    assert ended.json()["output"] == "row 1 [REDACTED:API_KEY]\n"
    assert (waiting.json()["running"], waiting.json()["output"]) == (False, "")
    left.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_thread_never_shows_what_a_deleted_one_of_its_id_left(client):
    """A deleted thread's id can be taken again, by another account too."""
    left = _followed("bg-theirs", at=100.0)
    with owned_thread(CALLER), _registry(), _left(left, thread_began=101.0):
        async with _computer({"bg-theirs": "theirs\n"}) as read:
            by_call = await _call_output(client, ended="true")
            by_id = await client.get(f"/api/v1/threads/{THREAD_ID}/commands/bg-theirs/output")
    assert (by_call.json()["running"], by_call.json()["output"]) == (False, "")
    assert by_id.status_code == 404
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_call_over_with_nothing_left_of_it_reads_as_empty_or_503(client):
    with owned_thread(CALLER), _registry():
        with _left(None):
            r = await _call_output(client, ended="true")
            assert (r.status_code, r.json()["output"]) == (200, "")
        unread = AsyncMock(side_effect=registry.ProgressUnavailable("redis down"))
        with patch.object(registry, "unanswered_job", new=unread):
            assert (await _call_output(client, ended="true")).status_code == 503


@pytest.mark.asyncio
async def test_output_is_redacted_of_the_thread_owners_and_the_computer_owners_secrets(client):
    secrets = {CALLER: {"API_KEY": "my-secret-value"}, "computer-owner": {"API_KEY": "their-secret-value"}}
    with owned_thread(CALLER), _registry(_followed("bg-1")):
        async with _computer({"bg-1": "a my-secret-value b their-secret-value\n"}, secrets=secrets):
            r = await _call_output(client)
    assert r.json()["output"] == "a [REDACTED:API_KEY'] b [REDACTED:API_KEY]\n"


@pytest.mark.asyncio
async def test_a_secret_only_partly_in_the_read_is_not_shown(client):
    key = "-----BEGIN KEY-----\nfirst-half\nsecond-half\n-----END KEY-----"
    secrets = {CALLER: {"TOKEN": "my-secret-value", "KEY": key}}
    # Read between two writes of one, and with the start of another cut off.
    written = {
        "loading my-secret-va": "loading ",
        "second-half\n-----END KEY-----\nnext\n": "\nnext\n",
        "comparing 98%": "comparing 98%",
        # Cut inside a character of it, which decodes as a replacement.
        "loading my-secret-\ufffd": "loading ",
    }
    for tail, shown in written.items():
        with owned_thread(CALLER), _registry(_followed("bg-1")):
            async with _computer({"bg-1": tail}, secrets=secrets):
                assert (await _call_output(client)).json()["output"] == shown


@pytest.mark.parametrize(
    ("tail", "shown"),
    [
        # The cut one holds the whole of another, at its start or its end.
        ("open https://db.example.com?token=s3cr", "open "),
        ("3cret/my-secret-value\nnext\n", "\nnext\n"),
        # Dropping the start of one must not leave most of a whole other.
        ("key wxyz-1234-abcd", "key "),
        ("1234-wxyz-abcd\nnext\n", "\nnext\n"),
        # A whole one at the end is still named.
        ("key my-secret-value", "key [REDACTED:TOKEN]"),
    ],
)
def test_a_cut_secret_that_overlaps_a_whole_one_leaves_nothing_of_either(tail, shown):
    secrets = {
        "HOST": "https://db.example.com",
        "URL": "https://db.example.com?token=s3cret-99",
        "TOKEN": "my-secret-value",
        "PATH": "s3cret/my-secret-value",
        "LEFT": "wxyz-1234-abcd",
        "NEXT": "abcd-5678-efgh",
        "RIGHT": "1234-wxyz-abcd",
        "LAST": "efgh-5678-1234",
    }
    assert secret_redactor.get_redactor().redact_excerpt(tail, secrets) == shown


@pytest.mark.parametrize(
    ("tail", "shown"),
    [
        ("cut-secret-end\nwhole\n", "whole\n"),
        # A progress bar redraws one line, so its last drawings still show.
        ("cut 98%\r99%\r100%", "99%\r100%"),
        ("one endless line", ""),
    ],
)
def test_a_cut_log_loses_the_line_it_was_cut_inside(tail, shown):
    with patch.object(output, "TAIL_BYTES", len(tail) - 1):
        assert output._from_a_line_start(tail) == (shown, True)
    with patch.object(output, "TAIL_BYTES", len(tail)):
        assert output._from_a_line_start(tail) == (tail, False)


def test_a_log_of_one_repeated_secret_shows_nothing_and_takes_a_bounded_time():
    keys = {f"KEY{i}": f"----BEGIN {i}\n" + "x" * 2400 for i in range(25)}
    rules = {f"RULE{i}": "-" * (4096 - i) for i in range(25)}
    # The page reads this on the event loop, which waits for it.
    started = time.process_time()
    shown = secret_redactor.get_redactor().redact_excerpt("-" * output.TAIL_BYTES, {**keys, **rules})
    assert (shown, time.process_time() - started < 2) == ("", True)


@pytest.mark.asyncio
async def test_a_read_that_fails_is_503(client):
    with owned_thread(CALLER), _registry(_followed("bg-1")):
        async with _computer({}) as read:
            read.side_effect = RuntimeError("unreachable")
            assert (await _call_output(client)).status_code == 503
    with owned_thread(CALLER), _registry(_followed("bg-1")):
        async with _computer({"bg-1": "line\n"}):
            with patch.object(output, "get_vault_secrets_of", new=AsyncMock(side_effect=RuntimeError("db down"))):
                assert (await _call_output(client)).status_code == 503
    with owned_thread(CALLER), _registry(_followed("bg-1")), patch.object(output, "READ_BUDGET_S", 0.01):
        async with _computer({"bg-1": "line\n"}):
            with patch.object(output.cr_db, "get_thread_command", new=lambda *_: asyncio.sleep(30)):
                assert (await _call_output(client)).status_code == 503
                url = f"/api/v1/threads/{THREAD_ID}/commands/bg-1/output"
                assert (await client.get(url)).status_code == 503
    unread = AsyncMock(side_effect=registry.ProgressUnavailable("redis down"))
    with owned_thread(CALLER), patch.object(registry, "thread_jobs", new=unread):
        assert (await _call_output(client)).status_code == 503


@pytest.mark.asyncio
async def test_a_background_command_reads_its_own_log_until_its_computer_stops(client):
    row = {"command_id": "bg-1", "computer_id": "c1", "job_ref": _ref("bg-1")}
    url = f"/api/v1/threads/{THREAD_ID}/commands/bg-1/output"

    def ledger(found):
        return patch.object(output.cr_db, "get_thread_command", new=AsyncMock(return_value=found))

    with owned_thread(CALLER):
        async with _computer({"bg-1": "line\n"}):
            with ledger(row):
                assert (await client.get(url)).json()["output"] == "line\n"
        async with _computer({"bg-1": "line\n"}, up=False):
            with ledger(row):
                assert (await client.get(url)).json()["output"] == ""
        with ledger(None), _registry(), _left(None):
            assert (await client.get(url)).status_code == 404


@pytest.mark.asyncio
async def test_a_command_a_subagent_set_aside_is_read_by_its_id_though_it_has_no_row(client):
    url = f"/api/v1/threads/{THREAD_ID}/commands/bg-1/output"
    aside = _followed("bg-1", agent="task:abc")
    with owned_thread(CALLER), _registry(aside):
        async with _computer({"bg-1": "line\n"}):
            assert (await client.get(url)).json()["output"] == "line\n"
    # Stopped at its run's end, with no call left to answer with its output.
    with owned_thread(CALLER), _registry(), _left(aside) as left:
        async with _computer({"bg-1": "line\n"}):
            assert (await client.get(url)).json()["output"] == "line\n"
    left.assert_awaited_once_with(THREAD_ID, "bg-1")


@pytest.mark.asyncio
async def test_someone_elses_output_is_refused_before_anything_is_read(client):
    with owned_thread("someone-else"), _registry() as jobs:
        assert (await _call_output(client)).status_code in (403, 404)
        other = await client.get(f"/api/v1/threads/{THREAD_ID}/commands/bg-1/output")
        assert other.status_code in (403, 404)
    jobs.assert_not_awaited()
