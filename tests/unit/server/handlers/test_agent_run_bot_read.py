"""A turn is built as the bot the route read, which its config was resolved
under, even when the thread's row no longer names that bot by the time the
turn reads it: a bot deleted mid-send leaves its conversation an ordinary
thread, and re-reading it there would build an ordinary agent on a config
resolved under the bot's profile."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.handlers.chat.request_prep import PriorThread
from src.server.models.bot import BotToolsSettings
from src.server.models.chat import ChatRequest
from src.server.services.agent_profiles import TurnBot
from src.server.services.bots.profile import BotTurn
from src.server.services.shared_workspaces.turn import TurnIdentity
from src.server.services.turn_runtime import TurnRoute

AGENT_RUN = "src.server.handlers.chat.agent_run"


class _Admitted(Exception):
    """Raised at START, to end the run there."""


@pytest.mark.asyncio
async def test_a_bot_deleted_mid_send_keeps_the_scope_its_config_was_resolved_under():
    from src.server.handlers.chat.agent_run import astream_agent_workflow

    route_bot = TurnBot(
        "b-1",
        BotTurn(
            name="Ada", handle="ada", description="", keeps_description=False,
            work_style="auto", reply_style="one_answer", hands_to=None,
            tools=BotToolsSettings(words_off=["web"]),
        ),
    )
    config = MagicMock()
    config.llm.name = "claude-test"
    read = AsyncMock()
    skill_names = MagicMock(return_value=None)
    with (
        patch(f"{AGENT_RUN}.runtime"),
        patch(f"{AGENT_RUN}.WorkspaceManager") as workspaces,
        # The delete committed: the thread's row names no bot.
        patch(f"{AGENT_RUN}.ensure_thread", new=AsyncMock(return_value=PriorThread(bot_id=None))),
        patch(f"{AGENT_RUN}.TurnBot.read", new=read),
        patch(f"{AGENT_RUN}.turn_skill_names", new=skill_names),
        patch(f"{AGENT_RUN}.wait_or_steer", new=AsyncMock(return_value=(True, None))),
        patch(f"{AGENT_RUN}.read_disk_notice", new=AsyncMock(return_value=(None, False))),
        patch("src.server.services.shared_workspaces.turn.get_user_profile_for_prompt", new=AsyncMock(return_value=None)),
        patch(f"{AGENT_RUN}._resolve_fork", return_value=("Q", None)),
        patch(f"{AGENT_RUN}._resolve_origin_meta", new=AsyncMock(return_value={})),
        patch(f"{AGENT_RUN}.carry.carried_pair", new=MagicMock(return_value={})),
        patch(f"{AGENT_RUN}.init_tracking", return_value=(MagicMock(), MagicMock())),
        patch(f"{AGENT_RUN}.begin_run", new=AsyncMock(side_effect=_Admitted())) as begin,
        patch("src.server.database.runs.lifecycle.get_latest_attempt", new=AsyncMock(return_value=None)),
    ):
        workspaces.get_instance.return_value.has_ready_session.return_value = True
        gen = astream_agent_workflow(
            request=ChatRequest(workspace_id="ws-1", messages=[{"role": "user", "content": "hi"}]),
            thread_id="t-1",
            run_id="r-1",
            user_input="hi",
            user_id="u-1",
            route=TurnRoute("ws-1", "analyst", "u-1"),
            identity=TurnIdentity("u-1", "u-1", "u-1"),
            is_byok=False,
            config=config,
            bot=route_bot,
        )
        try:
            async for _ in gen:
                pass
        except Exception:
            pass
        finally:
            await gen.aclose()
    begin.assert_awaited_once()
    read.assert_not_awaited()
    (_, scope), _ = skill_names.call_args
    assert scope == route_bot.scope and scope.ceiling is not None
