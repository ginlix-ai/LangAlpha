"""
Tests for src/server/handlers/chat/request_prep.py: the thread row and the
turn context built from it.

Covers:
- ensure_thread: correct DB call with kwargs, title generation, and the
  prior-turn snapshot
- build_turn_context: origin and surface from the request, and the turn's zones
- provenance_metadata: the display labels a turn's query row carries
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from src.server.handlers.chat.request_prep import (
    PriorThread,
    build_turn_context,
    provenance_metadata,
)

from tests.unit.server.thread_rows import thread_row


PREP = "src.server.handlers.chat.request_prep"


# ---------------------------------------------------------------------------
# ensure_thread
# ---------------------------------------------------------------------------


class TestEnsureThread:
    @pytest.fixture(autouse=True)
    def _no_prior_row(self):
        """Default every case to a thread that does not exist yet."""
        with patch(
            f"{PREP}.qr_db.get_thread_by_id",
            new_callable=AsyncMock,
            return_value=None,
        ) as mock_read:
            yield mock_read

    @pytest.mark.asyncio
    async def test_basic_call(self):
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock) as mock_db:
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hello"
            )

        mock_db.assert_called_once_with(
            workspace_id="ws-1",
            conversation_thread_id="t-1",
            user_id="u-1",
            initial_query="hello",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "created, query, issued", [(True, "", True), (True, "hello", False), (False, "", False)]
    )
    async def test_a_thread_made_with_no_words_to_title_it_gets_a_placeholder(
        self, created, query, issued
    ):
        """No title call follows, so its handle is written where it is made."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock, return_value=created),
            patch("src.server.services.thread_title.schedule_title_generation"),
            patch("src.server.services.thread_handles.issue_new", new_callable=AsyncMock) as issue,
        ):
            await ensure_thread(request, "t-1", "ws-1", "u-1", initial_query=query)

        if issued:
            issue.assert_awaited_once_with("t-1", None)
        else:
            issue.assert_not_called()

    @pytest.mark.asyncio
    async def test_with_external_thread(self):
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = "ext-123"
        request.platform = "slack"
        request.origin = None
        request.subagents_allowed = None

        with patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock) as mock_db:
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        call_kwargs = mock_db.call_args.kwargs
        assert call_kwargs["external_id"] == "ext-123"
        assert call_kwargs["platform"] == "slack"

    @pytest.mark.asyncio
    async def test_default_initial_query(self):
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock) as mock_db:
            await ensure_thread(request, "t-1", "ws-1", "u-1")

        call_kwargs = mock_db.call_args.kwargs
        assert call_kwargs["initial_query"] == ""

    @pytest.mark.asyncio
    async def test_origin_passed_as_metadata(self):
        """request.origin lands in thread metadata under the 'origin' key."""
        from src.server.handlers.chat.request_prep import ensure_thread
        from src.server.models.chat import ThreadOrigin

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = ThreadOrigin(type="agent", id="home-t-1")
        request.subagents_allowed = None

        with patch(
            f"{PREP}.qr_db.ensure_thread_exists",
            new_callable=AsyncMock,
            return_value=False,
        ) as mock_db:
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hi"
            )

        assert mock_db.call_args.kwargs["metadata"] == {
            "origin": {"type": "agent", "id": "home-t-1"}
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("named", [True, False, None])
    async def test_a_named_switch_reaches_the_create(self, named):
        """The switch a send names goes to the create; ensure_thread_exists
        applies it only if the row is new."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = named

        with patch(
            f"{PREP}.qr_db.ensure_thread_exists",
            new_callable=AsyncMock,
            return_value=False,
        ) as mock_db:
            await ensure_thread(request, "t-1", "ws-1", "u-1")

        assert mock_db.call_args.kwargs.get("subagents_allowed") is named

    @pytest.mark.asyncio
    async def test_title_generation_on_create(self):
        """A newly created thread with a first query spawns title generation."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.ensure_thread_exists",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "src.server.services.thread_title.schedule_title_generation"
            ) as mock_schedule,
        ):
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hello"
            )

        mock_schedule.assert_called_once()
        assert mock_schedule.call_args.kwargs["thread_id"] == "t-1"
        assert mock_schedule.call_args.kwargs["expected_title"] == "hello"

    @pytest.mark.asyncio
    async def test_no_title_generation_on_existing_thread(self):
        """created=False (pre-created or follow-up turn) must not re-title."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.ensure_thread_exists",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch(
                "src.server.services.thread_title.schedule_title_generation"
            ) as mock_schedule,
        ):
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hello"
            )

        mock_schedule.assert_not_called()

    @pytest.mark.asyncio
    async def test_prior_row_read_before_the_ensure_stamps_it(self):
        """The read has to see the row as it was, so it runs first."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        calls: list[str] = []
        stamp = datetime(2026, 3, 1, 14, 30, tzinfo=UTC)

        async def _read(_thread_id):
            calls.append("read")
            return thread_row(updated_at=stamp, metadata={"origin": {"type": "automation"}})

        async def _ensure(**_kwargs):
            calls.append("ensure")
            return False

        with (
            patch(f"{PREP}.qr_db.get_thread_by_id", new=_read),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new=_ensure),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": stamp},
            ),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hi"
            )

        assert calls == ["read", "ensure"]
        assert prior.last_turn_at == stamp

    @pytest.mark.asyncio
    async def test_the_prior_turn_is_the_last_attempt_not_the_thread_stamp(self):
        """A rename or a share bumps ``updated_at`` between turns, and a losing
        concurrent POST bumps it on another worker; an attempt row is written
        only by an admitted turn."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        renamed_at = datetime(2026, 3, 4, 9, 0, tzinfo=UTC)
        last_turn = datetime(2026, 3, 1, 14, 30, tzinfo=UTC)

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=renamed_at),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": last_turn},
            ),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert prior.last_turn_at == last_turn

    @pytest.mark.asyncio
    async def test_naive_prior_stamp_becomes_aware(self):
        """A naive stamp would raise against the envelope's aware clock."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=datetime(2026, 3, 1, 14, 30)),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": datetime(2026, 3, 1, 14, 30)},
            ),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert prior.last_turn_at == datetime(2026, 3, 1, 14, 30, tzinfo=UTC)

    @pytest.mark.asyncio
    async def test_the_previous_run_settled_when_the_ledger_says(self):
        """A run cancelled mid-call refreshed the provider's cache but stamped
        nothing in the checkpoint; its settle time reaches the turn's build."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        started = datetime(2026, 3, 1, 14, 30, tzinfo=UTC)
        settled = datetime(2026, 3, 1, 14, 31, tzinfo=UTC)

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=settled),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": started, "status": "cancelled", "usage_settled_at": settled},
            ),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert prior.last_run_settled_at == settled
        ctx = build_turn_context(
            MagicMock(origin=None, timezone=None, locale=None), prior, user_profile=None
        )
        assert ctx.previous_run_settled_at == settled

    @pytest.mark.asyncio
    async def test_an_attempt_whose_input_never_reached_the_graph_leaves_the_cache_clock(self):
        """It made no model call, so the cache counts from the attempt before."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        called = datetime(2026, 3, 1, 14, 0, tzinfo=UTC)
        refused = datetime(2026, 3, 1, 14, 31, tzinfo=UTC)

        async def _latest(_thread_id, before_turn=None, before_run=None, without_key=None):
            if without_key == "pending_input":
                return {"created_at": called, "status": "completed", "usage_settled_at": called}
            return {
                "created_at": refused,
                "status": "error",
                "usage_settled_at": refused,
                "metadata": {"pending_input": {"checkpoint_id": None}},
            }

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=refused),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(f"{PREP}.tl_db.get_latest_attempt", new=_latest),
            patch("src.server.database.runs.lifecycle.get_latest_attempt", new=_latest),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert (prior.last_turn_at, prior.last_run_settled_at) == (refused, called)

    @pytest.mark.asyncio
    async def test_a_forks_cache_clock_reads_the_newest_attempt(self):
        """A regenerate soon after the attempt it discards finds the cache
        that attempt refreshed, so its settle time is the one that counts."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        request.fork_from_turn = 3
        request.checkpoint_id = "ckpt-3"
        before = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
        discarded = datetime(2026, 3, 4, 9, 0, tzinfo=UTC)

        async def _latest(_thread_id, before_turn=None):
            stamp = before if before_turn is not None else discarded
            return {"created_at": stamp, "status": "completed", "usage_settled_at": stamp}

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=discarded),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(f"{PREP}.tl_db.get_latest_attempt", new=_latest),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert (prior.last_turn_at, prior.last_run_settled_at) == (before, discarded)

    @pytest.mark.asyncio
    async def test_a_run_settled_before_the_ledger_stamped_it_counts_from_its_duration(self):
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        started = datetime(2026, 3, 1, 14, 30)

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=started),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": started, "status": "completed", "execution_time": 42.5},
            ),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert prior.last_run_settled_at == started + timedelta(seconds=42.5)

    @pytest.mark.asyncio
    async def test_a_fork_measures_from_the_turn_before_the_fork(self):
        """An edit of turn 3 discards turns 3 and later; the history the model
        reads ends at turn 2, so that is the prior turn."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        request.fork_from_turn = 3
        request.checkpoint_id = "ckpt-3"
        before = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=datetime(2026, 3, 4, 9, 0, tzinfo=UTC)),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                return_value={"created_at": before},
            ) as latest,
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        # The newest attempt is read beside the predecessor: it is what last
        # refreshed the provider's cache over the history the fork keeps.
        assert latest.await_args_list == [call("t-1", before_turn=3), call("t-1")]
        assert prior.last_turn_at == before

    @pytest.mark.asyncio
    async def test_a_plain_turn_reads_the_newest_attempt(self):
        """Without a checkpoint there is no fork, whatever ``fork_from_turn`` says."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None
        request.fork_from_turn = None
        request.checkpoint_id = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=datetime(2026, 3, 4, 9, 0, tzinfo=UTC)),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(
                f"{PREP}.tl_db.get_latest_attempt", new_callable=AsyncMock, return_value=None
            ) as latest,
        ):
            await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        latest.assert_awaited_once_with("t-1", before_turn=None)

    @pytest.mark.asyncio
    async def test_a_thread_that_never_ran_has_no_prior_turn(self):
        """The create-first web flow leaves a thread behind when the send never
        happened; its ``updated_at`` is not a turn."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(updated_at=datetime(2026, 3, 1, 14, 30, tzinfo=UTC)),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
            patch(f"{PREP}.tl_db.get_latest_attempt", new_callable=AsyncMock, return_value=None),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query=""
            )

        assert prior.last_turn_at is None

    @pytest.mark.asyncio
    async def test_first_turn_has_no_prior(self):
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hi"
            )

        assert prior.last_turn_at is None

    @pytest.mark.asyncio
    async def test_failed_attempt_read_still_starts_the_turn(self):
        """Context, not correctness: a failed attempt read degrades to no prior
        attempt, and keeps what the row said."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(title="t", handle="bright-owl"),
            ),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                side_effect=RuntimeError("pool down"),
            ),
            patch(
                f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock
            ) as mock_db,
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hi"
            )

        assert prior == PriorThread(title="t", handle="bright-owl")
        mock_db.assert_called_once()

    @pytest.mark.asyncio
    async def test_failed_attempt_read_keeps_the_bot_that_answers(self):
        """A bot's conversation stays the bot's when only the attempt read
        fails, rather than running as an ordinary agent."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.external_thread_id = None
        request.platform = None
        request.origin = None
        request.subagents_allowed = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                return_value=thread_row(
                    title="Scout",
                    bot_id="b-1",
                    bot_role="conversation",
                ),
            ),
            patch(
                f"{PREP}.tl_db.get_latest_attempt",
                new_callable=AsyncMock,
                side_effect=RuntimeError("pool down"),
            ),
            patch(f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock),
        ):
            prior = await ensure_thread(
                request, "t-1", "ws-1", "u-1", initial_query="hi"
            )

        assert prior.bot_id == "b-1"
        assert prior.last_turn_at is None
        assert prior.last_run_settled_at is None

    @pytest.mark.asyncio
    async def test_failed_thread_read_refuses_the_turn(self):
        """The row says whether a bot answers, so a turn that cannot read it
        is refused rather than run as the wrong agent."""
        from src.server.handlers.chat.request_prep import ensure_thread

        request = MagicMock()
        request.origin = None

        with (
            patch(
                f"{PREP}.qr_db.get_thread_by_id",
                new_callable=AsyncMock,
                side_effect=RuntimeError("pool down"),
            ),
            patch(f"{PREP}.tl_db.get_latest_attempt", new_callable=AsyncMock),
            patch(
                f"{PREP}.qr_db.ensure_thread_exists", new_callable=AsyncMock
            ) as mock_db,
            pytest.raises(RuntimeError),
        ):
            await ensure_thread(request, "t-1", "ws-1", "u-1", initial_query="hi")

        mock_db.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_title_generation_without_llm_service(self):
        """The scheduler owns llm_service resolution, so neither creation door
        carries a `getattr(runtime, ...)` locator that could drift."""
        from src.server.services.thread_title import schedule_title_generation

        with patch("src.server.runtime") as mock_setup:
            mock_setup.llm_service = None
            assert (
                schedule_title_generation(
                    thread_id="t-1",
                    user_id="u-1",
                    first_query="hello",
                    expected_title="hello",
                )
                is None
            )


# ---------------------------------------------------------------------------
# build_turn_context
# ---------------------------------------------------------------------------


class TestBuildTurnContext:
    def _request(self, origin=None, platform=None, surface_rules=None):
        request = MagicMock(timezone="UTC", locale="en-US")
        request.origin = origin
        request.subagents_allowed = None
        request.platform = platform
        request.surface_rules = surface_rules
        return request

    def test_origin_comes_from_the_request(self):
        from src.server.models.chat import ThreadOrigin

        ctx = build_turn_context(
            self._request(
                origin=ThreadOrigin(type="agent", id="home-t-1", agent="chief_of_staff")
            ),
            PriorThread(),
            user_profile=None,
        )

        # The display-only keys never reach the model's context.
        assert (ctx.origin.kind, ctx.origin.agent, ctx.origin.thread_id) == (
            "agent",
            "chief_of_staff",
            "home-t-1",
        )
        # No report-back was reserved for it.
        assert ctx.origin.reports_back is None

    def test_a_wired_hand_off_says_its_thread_is_told_where_message_agent_is_bound(self):
        from src.server.models.chat import ThreadOrigin
        from src.server.services.turn_origin import REPORTS_BACK_CLAUSE

        request = self._request(
            origin=ThreadOrigin(type="agent", id="home-t-1", agent="chief_of_staff")
        )
        request.origin_home_thread_id = "home-t-1"

        bound = build_turn_context(request, PriorThread(), user_profile=None)
        shared = build_turn_context(
            request, PriorThread(), user_profile=None, own_data=False
        )

        assert bound.origin.reports_back == REPORTS_BACK_CLAUSE
        assert shared.origin.reports_back is None

    def test_the_send_carries_its_skip_and_when_the_server_received_it(self):
        """The cold summary a send can skip is judged at its arrival, ahead of
        admission and the workspace's start."""
        request = self._request()
        request.keep_full_context = True
        ctx = build_turn_context(request, PriorThread(), user_profile=None, sent_at=1_700.0)

        assert (ctx.keep_full_context, ctx.sent_at) == (True, 1_700.0)

    def test_a_manual_follow_up_carries_no_origin(self):
        """A person replying in an automation's thread is waiting; the thread's origin must not say otherwise."""
        ctx = build_turn_context(self._request(), PriorThread(), user_profile=None)

        assert ctx.origin is None

    def test_surface_comes_from_the_request_alone(self):
        stamp = datetime(2026, 3, 1, 14, 30, tzinfo=UTC)
        ctx = build_turn_context(
            self._request(platform="slack", surface_rules="reply in one block"),
            PriorThread(last_turn_at=stamp),
            user_profile=None,
        )

        assert (ctx.platform, ctx.surface_rules) == ("slack", "reply in one block")
        assert ctx.last_turn_at == stamp


# ---------------------------------------------------------------------------
# provenance_metadata: the query row's display labels
# ---------------------------------------------------------------------------


class TestProvenanceMetadata:
    def test_a_report_back_turn_names_its_source_and_surface(self):
        from src.server.models.chat import ChatRequest, TaskReport, ThreadOrigin

        request = ChatRequest(
            platform="telegram",
            origin=ThreadOrigin(type="automation", id="a-1", name="NVDA Earnings"),
            report_source=TaskReport(kind="task", task_id="k3x9", display_id="Task-k3x9"),
        )

        assert provenance_metadata(request) == {
            "origin": {"type": "automation", "id": "a-1", "name": "NVDA Earnings"},
            "platform": "telegram",
            "report_source": {
                "kind": "task",
                "task_id": "k3x9",
                "display_id": "Task-k3x9",
                "failed": False,
            },
        }

    def test_a_plain_user_turn_carries_none(self):
        from src.server.models.chat import ChatRequest

        assert provenance_metadata(ChatRequest()) == {}


# ---------------------------------------------------------------------------
# build_turn_context: the turn's zones
# ---------------------------------------------------------------------------


class TestTurnZones:
    def _zones(self, request_tz, locale="en-US", profile=None):
        request = MagicMock(timezone=request_tz, locale=locale)
        request.origin = None
        ctx = build_turn_context(request, PriorThread(), user_profile=profile)
        return ctx.timezone, ctx.tool_timezone

    def test_valid_request_zone(self):
        assert self._zones("America/New_York") == (
            "America/New_York",
            "America/New_York",
        )

    def test_invalid_zone_falls_back_to_the_locale(self):
        with patch(
            f"{PREP}.get_locale_config",
            return_value={"timezone": "Asia/Shanghai"},
        ):
            assert self._zones("Invalid/Zone", "zh-CN") == (None, "Asia/Shanghai")

    @pytest.mark.parametrize("malformed", ["../etc/passwd", "America", "x" * 300])
    def test_a_malformed_zone_falls_back_like_an_unknown_one(self, malformed):
        """ZoneInfo refuses these as ValueError or OSError, not as an unknown
        name; the turn must still get a clock rather than fail."""
        with patch(f"{PREP}.get_locale_config", return_value={"timezone": "UTC"}):
            assert self._zones(malformed) == (None, "UTC")

    def test_none_locale_uses_default(self):
        with patch(
            f"{PREP}.get_locale_config",
            return_value={"timezone": "UTC"},
        ) as mock_locale:
            assert self._zones(None, None) == (None, "UTC")

        mock_locale.assert_called_once_with("en-US", "en")

    def test_profile_zone_wins_over_the_request(self):
        zones = self._zones("America/New_York", profile={"timezone": "Asia/Shanghai"})
        assert zones == ("Asia/Shanghai", "Asia/Shanghai")

    def test_invalid_profile_zone_falls_to_the_request(self):
        zones = self._zones("Europe/London", profile={"timezone": "Not/AZone"})
        assert zones == ("Europe/London", "Europe/London")

    def test_a_channel_turn_with_no_zone_gets_the_profile_zone(self):
        """The gateway and the automation executor send neither zone nor
        locale; the agent's clock is on the profile zone, so tools must be."""
        zones = self._zones(None, None, profile={"timezone": "Asia/Shanghai"})
        assert zones == ("Asia/Shanghai", "Asia/Shanghai")

    def test_an_unnamed_zone_reaches_tools_but_not_the_stamp(self):
        """An automation's request names no zone, and a failed profile read
        answers None: tools read the locale default, but the stamp is given no
        zone, so it keeps the one the frozen identity states."""
        with patch(
            f"{PREP}.get_locale_config",
            return_value={"timezone": "America/New_York"},
        ):
            assert self._zones(None, None, profile=None) == (None, "America/New_York")
