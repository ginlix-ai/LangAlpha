"""A hosted persistent turn on a thread that already ran another way is refused
with a 409 before it starts; everything else passes."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.services.llm.thread_model import refuse_late_hosted_persistent

LINEAGE = "src.server.services.llm.thread_model.runs_in"
OTHER = AsyncMock(return_value=frozenset({("gpt-6.3-astra", "medium")}))
SAME = frozenset({("gpt-6.3-astra", "persistent")})
METADATA = "src.server.services.llm.thread_model.threads_read.get_thread_metadata"
NEWEST = "src.server.services.llm.thread_model.newest_run"


@pytest.fixture(autouse=True)
def _own_thread():
    with patch(METADATA, new=AsyncMock(return_value={})), patch(NEWEST, new=AsyncMock(return_value=7)):
        yield


def _config(model, effort, steady=None):
    return SimpleNamespace(
        llm=SimpleNamespace(name=model),
        llm_client=SimpleNamespace(metadata={"reasoning_effort": effort}),
        steady_llm_client=steady,
        runs_on={"id": model, "effort": effort},
    )


@pytest.mark.asyncio
async def test_late_hosted_persistent_is_refused():
    with patch(LINEAGE, new=OTHER):
        with pytest.raises(HTTPException) as exc:
            await refuse_late_hosted_persistent(
                "t-1", _config("gpt-6.3-astra", "persistent")
            )
    assert exc.value.status_code == 409
    assert exc.value.detail["code"] == "persistent_needs_new_thread"


@pytest.mark.asyncio
async def test_a_turn_nobody_waits_on_runs_at_the_steady_level_instead():
    """A report-back or hand-off would be dropped by the 409, and the thread's
    history already rules persistent out, so it runs the steady twin."""
    steady = SimpleNamespace(metadata={"reasoning_effort": "medium"})
    config = _config("gpt-6.3-astra", "persistent", steady=steady)
    with patch(LINEAGE, new=OTHER):
        await refuse_late_hosted_persistent("t-1", config, fall_back=True)
    assert config.llm_client is steady
    assert config.steady_llm_client is None
    assert config.runs_on["effort"] == "medium"


@pytest.mark.asyncio
async def test_a_thread_that_stayed_persistent_passes():
    with patch(LINEAGE, new=AsyncMock(return_value=SAME)):
        horizon = await refuse_late_hosted_persistent(
            "t-1", _config("gpt-6.3-astra", "persistent")
        )
    # Its START refuses once a run newer than the one it was judged on starts.
    assert horizon == 7


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model, effort",
    [
        ("gpt-6.3-astra", "medium"),  # not a persistent turn
        ("gpt-6.3-astra-oauth", "persistent"),  # client mode has no such rule
        ("gpt-6.2-sol", "persistent"),  # no persistent mode at all
    ],
)
async def test_other_turns_never_ask_the_ledger(model, effort):
    lineage = AsyncMock(return_value=frozenset())
    with patch(LINEAGE, new=lineage):
        await refuse_late_hosted_persistent("t-1", _config(model, effort))
    lineage.assert_not_called()


def _fork(**over):
    return {"fork": {
        "kind": "fork", "thread_id": "src", "cut": "through_turn", "turn_index": 4,
        "checkpoint_id": "cp", "copy_scratchpad": False, "tasks": 0, "title": None,
        "at": "2026-12-01T00:00:00Z", "by": "u", **over,
    }}


_SNAPSHOT = {
    "turn_base": 6, "checkpoint_id": "cp",
    "ancestors": [
        {"thread_id": "root", "first_turn": 0, "through_turn": 2,
         "response_id": "r1", "run_horizon": 7, "runs_through": 3},
        {"thread_id": "src", "first_turn": 3, "through_turn": 5,
         "response_id": "r2", "run_horizon": 9, "runs_through": 6},
    ],
    # Summaries carried in are text, not output: never a span.
    "context_sources": ["elsewhere"],
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "threads, spans",
    [
        ({"t-1": {}}, []),
        # A copied fork holds its source's turns up to the cut.
        ({"t-1": _fork()}, [("src", None, 4, None)]),
        ({"t-1": _fork(checkpoint_id=None)}, []),
        # A snapshot fork reads each borrowed span up to the run it saw.
        ({"t-1": _fork(borrow=_SNAPSHOT)}, [("root", 0, 2, 7), ("src", 3, 5, 9)]),
        # A side chat borrows no turns but holds its parent's, up to the
        # parent's latest when it opened.
        (
            {"t-1": _fork(kind="side_chat", borrow={"turn_base": 0, "checkpoint_id": "cp"})},
            [("src", None, 4, None)],
        ),
        # A fork of a side chat: the side chat's own turns from the fork's
        # lineage, its parent's from the side chat's, each bounded where it
        # was recorded.
        (
            {
                "t-1": _fork(thread_id="side", borrow={
                    "turn_base": 2, "checkpoint_id": "cp",
                    "ancestors": [{"thread_id": "side", "first_turn": 0, "through_turn": 1,
                                   "response_id": "r", "run_horizon": 3, "runs_through": 2}],
                    "context_sources": ["parent"],
                }),
                "side": _fork(kind="side_chat", thread_id="parent", turn_index=8,
                              borrow={"turn_base": 0, "checkpoint_id": "cp"}),
            },
            [("side", 0, 1, 3), ("parent", None, 8, None)],
        ),
    ],
)
async def test_a_fork_is_judged_on_the_turns_it_inherited(threads, spans):
    """For a fork made before what it inherited was kept, read from its
    sources now, each bounded where its lineage was recorded."""
    from src.server.services.llm.thread_model import inherited_runs

    read = []

    async def runs_in(found, own=None):
        read.extend(tuple(span) for span in found)
        return frozenset()

    async def metadata(thread_id):
        return threads.get(thread_id, {})

    with patch(METADATA, new=metadata), patch(LINEAGE, new=runs_in):
        await inherited_runs("t-1")
    assert sorted(read, key=str) == sorted(spans, key=str)


@pytest.mark.asyncio
async def test_what_a_fork_inherited_is_kept_from_its_making():
    """Editing the source later deletes the rows the fork's turns came from:
    the fork is judged on what it holds, not on the source as it is now."""
    from src.server.services.llm.thread_model import inherited_runs

    kept = _fork(inherited_runs=[["gpt-6.3-astra", "medium"]])
    sources = AsyncMock(return_value=SAME)
    with patch(METADATA, new=AsyncMock(return_value=kept)), patch(LINEAGE, new=sources):
        assert await inherited_runs("t-1") == {("gpt-6.3-astra", "medium")}
    sources.assert_not_called()


@pytest.mark.asyncio
async def test_a_fork_whose_inherited_turns_ran_otherwise_is_refused():
    kept = _fork(inherited_runs=[["gpt-6.3-astra", "medium"]])
    with patch(METADATA, new=AsyncMock(return_value=kept)), patch(LINEAGE, new=AsyncMock(return_value=SAME)):
        with pytest.raises(HTTPException):
            await refuse_late_hosted_persistent("t-1", _config("gpt-6.3-astra", "persistent"))


@pytest.mark.asyncio
async def test_an_automation_turn_with_no_config_yet_is_not_checked():
    lineage = AsyncMock(return_value=frozenset())
    with patch(LINEAGE, new=lineage):
        await refuse_late_hosted_persistent("t-1", None)
    lineage.assert_not_called()


def test_the_refusal_at_admission_reaches_the_stream_with_its_code():
    """Found after the response began, it is an admission outcome: the SSE
    error carries its code and message rather than a generic failure."""
    from src.server.handlers.chat.admission_gate import ADMISSION_CONFLICT_CODES

    assert "persistent_needs_new_thread" in ADMISSION_CONFLICT_CODES


@pytest.mark.asyncio
async def test_a_long_chain_of_older_forks_reads_each_source_once():
    """Each snapshot fork names every earlier source, so a chain read without
    one visited set would expand the early ones again and again."""
    from src.server.services.llm.thread_model import inherited_runs

    depth = 12
    threads = {
        f"t{i}": _fork(thread_id=f"t{i - 1}", borrow={
            "turn_base": i, "checkpoint_id": "cp",
            "ancestors": [
                {"thread_id": f"t{j}", "first_turn": j, "through_turn": j,
                 "response_id": "r", "run_horizon": 1, "runs_through": 1}
                for j in range(i)
            ],
        })
        for i in range(1, depth + 1)
    }
    reads = []

    async def metadata(thread_id):
        reads.append(thread_id)
        return threads.get(thread_id, {})

    with patch(METADATA, new=metadata), patch(LINEAGE, new=AsyncMock(return_value=frozenset())):
        await inherited_runs(f"t{depth}")
    assert sorted(reads) == sorted(set(reads))
