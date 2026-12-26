"""Coverage for a thread output's completed-run reader, run labels and length cap.

``_runs_to_read`` bounds the read to the requested window (``turns``) and
returns one row per run; it used to concatenate every turn's text into one
blob. ``_run_block`` puts each run's text under a line naming the run: without
it an earlier run's text read as the newest one's, a run that wrote nothing
vanished, and a report-back read as another attempt at the work.

``_join_recent_turns`` then caps the joined output at ``MAX_OUTPUT_CHARS`` on
real turn boundaries (taken from the list, never rediscovered by scanning the
text) so a turn whose own markdown contains ``---`` is not mistaken for a
turn separator.
"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.thread_output import (
    MAX_OUTPUT_CHARS,
    _EMPTY_LATEST_FALLBACK_TURNS,
    _MAX_HISTORY_TURNS,
    _TURN_SEPARATOR,
    _join_recent_turns,
    _run_block,
    _runs_to_read,
    _truncate_single,
)
from src.server.contracts.wakeup_clock import user_zone_of
from src.server.services.history.committed import CommittedTexts, reply_text

_RECENT = "src.server.services.thread_output.get_recent_responses_for_thread"
_UTC = user_zone_of("UTC")


_COMMITTED = "src.server.services.thread_output.read_committed_texts"

# What each run committed by response id, as ``_response`` built it.
_TEXT: dict[str, str] = {}


def _response(turn_index: int, *texts: str, **fields) -> dict:
    if texts:
        _TEXT[f"r-{turn_index}"] = reply_text(fields.pop("posted", ()), "".join(texts))
    return {
        "conversation_response_id": f"r-{turn_index}",
        "conversation_thread_id": "t-1",
        "turn_index": turn_index,
        "status": "completed",
        **fields,
    }


@pytest.fixture(autouse=True)
def _committed():
    """A run's text is what its turn committed, read by id; here, from what
    ``_response`` built."""
    _TEXT.clear()

    async def read(thread_id, turns):
        return CommittedTexts({i: _TEXT[i] for i in turns if i in _TEXT}, frozenset())

    with patch(_COMMITTED, AsyncMock(side_effect=read)):
        yield


def _ids(runs: list[dict]) -> list[str]:
    return [r["conversation_response_id"] for r in runs]


# --- _runs_to_read: which runs a read shows ----------------------------------


@pytest.mark.asyncio
async def test_a_bot_turn_that_posted_reads_as_its_messages_not_its_closing_prose():
    """The chat shows a posting bot turn's messages and hides its closing
    prose as work; the output reads what the chat shows."""
    recent = AsyncMock(
        return_value=[_response(9, "Sent.", posted=("On it.", "Revenue rose 12%."))]
    )
    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)
    assert [r["main_text"] for r in runs] == ["On it.\n\nRevenue rose 12%."]


@pytest.mark.asyncio
async def test_a_bot_turn_the_chat_draws_nothing_of_has_no_reply():
    """Regression: a wake turn that posted nothing is stamped silent and the
    chat draws nothing of it, so its closing prose is no reply; the read
    falls back to the newest turn the chat did show."""
    silent = _response(10, "Nothing new; checking again at 3pm.", metadata={"posted_nothing": True})
    shown = _response(9, "Sent.", posted=("Revenue rose 12%.",))
    recent = AsyncMock(side_effect=[[silent], [shown, silent]])
    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)
    assert [(r["conversation_response_id"], r["main_text"]) for r in runs] == [
        ("r-9", "Revenue rose 12%."),
        ("r-10", ""),
    ]


@pytest.mark.asyncio
async def test_a_run_whose_last_reply_stopped_short_says_so_on_its_line():
    recent = AsyncMock(return_value=[_response(9, "Revenue was $1", created_at=_STARTED)])
    cut = CommittedTexts({"r-9": "Revenue was $1"}, frozenset(), ends={"r-9": "length"})
    with patch(_RECENT, recent), patch(_COMMITTED, AsyncMock(return_value=cut)):
        [run] = await _runs_to_read("t-1", turns=1)
    assert _run_block(run, run["main_text"], _UTC) == (
        "[Run started 2026-10-05 18:40 UTC, completed, reply cut off at the model's output limit]\nRevenue was $1"
    )


@pytest.mark.asyncio
async def test_turns_default_fetches_only_latest_run():
    """turns=1 asks the DB for one row, so older runs cannot leak in."""
    recent = AsyncMock(return_value=[_response(9, "latest answer")])

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)

    assert _ids(runs) == ["r-9"]
    recent.assert_awaited_once_with("t-1", limit=1)


@pytest.mark.asyncio
async def test_turns_n_keeps_runs_without_text():
    """A window keeps every run, a text-less one included, so a failure that
    wrote nothing still shows up between the runs around it."""
    window = [_response(1, "kept"), _response(2, status="error"), _response(3, "also")]
    recent = AsyncMock(return_value=window)

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=3)

    assert _ids(runs) == ["r-1", "r-2", "r-3"]
    recent.assert_awaited_once_with("t-1", limit=3)


@pytest.mark.asyncio
async def test_turns_zero_requests_recent_history_clamped():
    recent = AsyncMock(return_value=[_response(0, "a")])

    with patch(_RECENT, recent):
        await _runs_to_read("t-1", turns=0)

    recent.assert_awaited_once_with("t-1", limit=_MAX_HISTORY_TURNS)


@pytest.mark.asyncio
async def test_turns_large_n_is_clamped_to_ceiling():
    recent = AsyncMock(return_value=[_response(0, "x")])

    with patch(_RECENT, recent):
        await _runs_to_read("t-1", turns=10_000)

    recent.assert_awaited_once_with("t-1", limit=_MAX_HISTORY_TURNS)


@pytest.mark.asyncio
async def test_no_runs_returns_empty_without_a_second_read():
    recent = AsyncMock(return_value=[])

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1")

    assert runs == []
    recent.assert_awaited_once_with("t-1", limit=1)


@pytest.mark.asyncio
async def test_text_less_latest_brings_the_newest_run_with_text_beside_it():
    """A text-less newest run is shown with the newest earlier run that has
    text, not replaced by it: the old text must not pass as the new run's."""
    latest_only = [_response(9, status="error")]
    window = [_response(7, "real answer"), _response(8), _response(9, status="error")]
    recent = AsyncMock(side_effect=[latest_only, window])

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)

    assert _ids(runs) == ["r-7", "r-9"]
    assert recent.await_args_list[0].kwargs == {"limit": 1}
    assert recent.await_args_list[1].kwargs == {"limit": _EMPTY_LATEST_FALLBACK_TURNS}


@pytest.mark.asyncio
async def test_text_less_window_returns_only_the_newest_run():
    recent = AsyncMock(side_effect=[[_response(9)], [_response(8), _response(9)]])

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)

    assert _ids(runs) == ["r-9"]


@pytest.mark.asyncio
async def test_a_run_that_settled_between_the_reads_stands_alone():
    recent = AsyncMock(side_effect=[[_response(9)], [_response(9), _response(10, "new")]])

    with patch(_RECENT, recent):
        runs = await _runs_to_read("t-1", turns=1)

    assert _ids(runs) == ["r-10"]


@pytest.mark.asyncio
async def test_db_failure_propagates():
    """A read failure propagates (so the tool layer can surface an error)
    rather than being swallowed into an empty, success-looking result."""
    recent = AsyncMock(side_effect=RuntimeError("db down"))

    with patch(_RECENT, recent):
        with pytest.raises(RuntimeError):
            await _runs_to_read("t-1")


# --- _run_block: the line that names a run -----------------------------------

_STARTED = datetime(2026, 10, 5, 18, 40, tzinfo=timezone.utc)


def test_a_run_reads_under_its_start_time_in_the_users_zone():
    block = _run_block(
        _response(1, created_at=_STARTED), "SEED_OK", user_zone_of("America/New_York")
    )

    assert block == "[Run started 2026-10-05 14:40 EDT, completed]\nSEED_OK"


def test_a_failed_run_without_text_says_so():
    run = _response(2, status="error", created_at=_STARTED)

    assert _run_block(run, "", _UTC) == "[Run started 2026-10-05 18:40 UTC, failed, no text]"


@pytest.mark.parametrize(
    "key",
    ["report_back_analyst_thread_id", "report_back_ptc_thread_id"],
    ids=["this_build", "earlier_build"],
)
def test_a_report_back_names_the_analyst_thread_it_reports_on(key):
    """Runs from before this release name the analyst only under the earlier key."""
    run = _response(3, created_at=_STARTED, metadata={key: "a-thread"})

    assert _run_block(run, "It failed.", _UTC).startswith(
        "[Run started 2026-10-05 18:40 UTC, completed, a report-back on analyst thread a-thread]"
    )


def test_a_retried_run_carries_its_attempt():
    run = _response(4, created_at=_STARTED, attempt_no=2, status="cancelled")

    assert _run_block(run, "", _UTC) == (
        "[Run started 2026-10-05 18:40 UTC, stopped, attempt 2 of the same request, no text]"
    )


class _Catalog:
    def get_model_config(self, name):
        return {"display_name": "Model One"} if name == "m-one" else None


@pytest.fixture
def _catalog():
    with patch("src.llms.llm.LLM.get_model_config", return_value=_Catalog()):
        yield


@pytest.mark.parametrize(
    ("model", "named"),
    [
        # Named as `la models list` and a hand-off's `model` take it too.
        ("m-one", "started on Model One (m-one)"),
        # A model the catalog does not know reads by its name.
        ("m-gone", "started on m-gone"),
    ],
    ids=["catalog", "unknown"],
)
def test_a_run_names_the_model_it_started_on(_catalog, model, named):
    run = _response(7, created_at=_STARTED, metadata={"llm_model": model})

    assert _run_block(run, "x", _UTC).startswith(
        f"[Run started 2026-10-05 18:40 UTC, completed, {named}]"
    )


def test_a_run_with_no_model_recorded_names_none(_catalog):
    run = _response(8, created_at=_STARTED)

    assert " on " not in _run_block(run, "x", _UTC)


def test_a_live_run_without_text_has_none_yet():
    run = _response(5, created_at=_STARTED, status="in_progress")

    assert _run_block(run, "", _UTC).endswith("still running, no text yet]")


def test_a_naive_start_time_is_read_as_utc():
    run = _response(6, created_at=_STARTED.replace(tzinfo=None))

    assert _run_block(run, "x", _UTC).startswith("[Run started 2026-10-05 18:40 UTC,")


def test_an_unknown_zone_reads_as_utc():
    assert user_zone_of("Not/AZone").key == "UTC"


# --- _truncate_single: one turn, head-truncated -----------------------------


def test_truncate_single_under_limit_is_unchanged():
    assert _truncate_single("short output") == "short output"


def test_truncate_single_at_exactly_cap_is_unchanged():
    text = "y" * MAX_OUTPUT_CHARS
    assert _truncate_single(text) == text


def test_truncate_single_keeps_head():
    text = "A" * (MAX_OUTPUT_CHARS + 500)
    out = _truncate_single(text)

    assert out.startswith("A")
    assert out.endswith("[truncated — full output available in workspace]")
    assert "earlier turns truncated" not in out


# --- _join_recent_turns: list-aware length cap ------------------------------


def test_join_under_limit_joins_with_separator():
    assert _join_recent_turns(["a", "b"]) == f"a{_TURN_SEPARATOR}b"


def test_join_empty_returns_empty():
    assert _join_recent_turns([]) == ""
    assert _join_recent_turns(["", ""]) == ""


def test_single_turn_with_markdown_divider_is_not_a_turn_boundary():
    """Regression: a long SINGLE turn containing a markdown '---' rule keeps its
    head and is never relabeled as multiple truncated turns. The divider used
    to be read as a turn separator, gutting the answer to a fragment under a
    false '[earlier turns truncated]' banner.
    """
    # One turn whose body has a markdown horizontal rule well past the cap.
    text = "LEAD " + "x" * MAX_OUTPUT_CHARS + _TURN_SEPARATOR + "footer"
    out = _join_recent_turns([text])

    assert out.startswith("LEAD ")
    assert "earlier turns truncated" not in out
    assert out.endswith("[truncated — full output available in workspace]")


def test_join_multi_turn_drops_oldest_keeps_newest():
    """Over the cap, whole older turns are dropped from the front."""
    oldest = "O" * MAX_OUTPUT_CHARS  # alone nearly fills the cap
    out = _join_recent_turns([oldest, "middle", "NEWEST"])

    assert out.endswith("NEWEST")
    assert out.startswith("[earlier turns truncated")
    assert "OOO" not in out  # the oldest turn is gone entirely


def test_join_multi_turn_huge_newest_keeps_newest_head():
    """When the newest turn alone exceeds the cap, keep its head (the start of
    the most-recent answer) and drop older turns — not the tail of the newest.
    """
    newest = "NEWSTART " + "z" * (MAX_OUTPUT_CHARS + 100)
    out = _join_recent_turns(["OLD answer", newest])

    assert out.startswith("[earlier turns truncated")
    assert "NEWSTART " in out  # newest turn's head survives
    assert "OLD answer" not in out  # older turn dropped
    assert out.endswith("[truncated — full output available in workspace]")


# --- main_text: where a run's text comes from --------------------------------


@pytest.mark.asyncio
async def test_a_run_reads_the_text_its_turn_committed():
    committed = AsyncMock(
        return_value=CommittedTexts({"r-1": "committed text"}, frozenset())
    )
    with patch(_RECENT, AsyncMock(return_value=[_response(1)])), patch(
        _COMMITTED, committed
    ):
        runs = await _runs_to_read("t-1")
    assert runs[0]["main_text"] == "committed text"
    committed.assert_awaited_once_with("t-1", {"r-1": 1})


@pytest.mark.asyncio
async def test_a_long_report_before_a_turn_with_no_text_is_cut_to_fit_not_dropped():
    """The newest run wrote nothing, so the read shows the last run that did;
    that report is what the read is for, so a long one keeps its start."""
    from src.server.services.thread_output import extract_text_from_thread

    report = "Margins widened. " * 1000  # well over the cap on its own
    window = [_response(4, report), _response(5)]
    recent = AsyncMock(side_effect=lambda _t, limit: window[-limit:])

    with (
        patch(_RECENT, recent),
        patch("src.server.services.thread_output.get_thread_by_id", AsyncMock(return_value={"workspace_id": None})),
        patch("src.server.services.thread_output.tl_db.get_active_run", AsyncMock(return_value=None)),
    ):
        out = await extract_text_from_thread("t-1")

    assert "Margins widened." in out.text
    assert "[truncated — full output available in workspace]" in out.text
    assert "earlier turns truncated" not in out.text
    assert len(out.text) <= MAX_OUTPUT_CHARS
