"""A fork takes the title of its first message once, however soon the next
one follows it."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.agent.middleware.runtime_context.turn_context import TurnContext
from src.server.services import thread_title
from src.server.services.forks import carry
from src.server.services.forks.model import ForkLineage


async def _begin(monkeypatch, lock, message="And BETA?") -> tuple[Mock, AsyncMock]:
    retitle, acquire = Mock(), AsyncMock(return_value=lock)
    monkeypatch.setattr(carry, "_retitle", retitle)
    monkeypatch.setattr(carry, "get_cache_client", lambda: SimpleNamespace(acquire_lock=acquire))
    lineage = ForkLineage.model_construct(kind="fork", title="Margins", thread_id="t-0")
    await carry.ForkTurnStart(lineage, retitle=True).begin(
        TurnContext(),
        sandbox=None, layout=None, scratchpad=False,
        thread_id="t-1", user_id="u-1", message=message, timezone=None,
    )
    return retitle, acquire


@pytest.mark.asyncio
@pytest.mark.parametrize(("lock", "titled"), [(True, 1), (False, 0), (None, 0)])
async def test_a_message_after_the_one_that_titled_it_pays_for_no_other_title(monkeypatch, lock, titled):
    """With Redis out (None) nobody can tell, and a later message titles it."""
    retitle, _ = await _begin(monkeypatch, lock)
    assert retitle.call_count == titled


@pytest.mark.asyncio
async def test_a_message_with_no_words_leaves_the_title_to_the_next(monkeypatch):
    retitle, acquire = await _begin(monkeypatch, True, message=" ")
    retitle.assert_not_called()
    acquire.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("generated", "kept"), [(True, 1), (False, 0)])
async def test_only_a_call_that_gave_a_title_keeps_later_messages_from_trying(monkeypatch, generated, kept):
    """A title the same as the source's was given too; a call that failed lets go of the fork."""

    async def title():
        return "Margins", generated

    extend = AsyncMock()
    monkeypatch.setattr(carry, "get_cache_client", lambda: SimpleNamespace(extend_lock=extend))
    monkeypatch.setattr(thread_title, "schedule_title_generation", lambda **_: asyncio.create_task(title()))
    lineage = ForkLineage.model_construct(kind="fork", title="Margins", thread_id="t-0")

    carry._retitle(lineage, thread_id="t-1", user_id="u-1", message="And BETA?", timezone=None)
    await asyncio.sleep(0.01)

    assert extend.await_count == kept
