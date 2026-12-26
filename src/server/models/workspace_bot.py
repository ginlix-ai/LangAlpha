"""Request and response models for workspace bots (``/api/v1/workspace-bots``).

A workspace bot is made inside a shared workspace and lives there: it runs
on the workspace's computer, in its folder, with its memory, for the people
the workspace reaches. Each of them has a private chat of their own with
it, and each group chat it is called in has a conversation of its own. It is
shaped as a person's bot (``models/bot.py``) with its workspace beside it,
and with no ``thread_id`` or ``conversation``, as none is the bot's alone:
the model and effort it runs on are here instead. Its description is its
editors', so it never keeps its own.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.llms.reasoning import ReasoningLevel
from src.server.database.shared_workspaces import BotMakers
from src.server.models.bot import (
    DESCRIPTION_REQUIRED,
    BotDescription,
    BotHandle,
    BotName,
    BotOut,
    BotSettings,
)
from src.server.models.thread_post import ThreadPostFile

#: Who may make bots in a shared workspace (``shared_workspaces.bot_makers``,
#: migration 190's check).
BOT_MAKERS: tuple[BotMakers, ...] = ("members", "managers")

#: The refusal of a workspace bot that would keep its own description.
DESCRIPTION_IS_EDITORS = "A workspace bot's description is written by its editors."

_MODEL = Field(
    None,
    min_length=1,
    max_length=255,
    description="A model name as a thread takes one, checked against the "
    "editor's own models; null: the default. A caller who cannot run it "
    "may get another.",
)
_EFFORT = Field(None, description="As a thread's reasoning_effort.")


def _refuse_kept(settings: Optional[BotSettings]) -> None:
    if settings is not None and settings.keeps_description:
        raise ValueError(DESCRIPTION_IS_EDITORS)


class WorkspaceBotCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workspace_id: str = Field(
        min_length=1, max_length=64, description="The shared workspace the bot lives in."
    )
    name: BotName
    handle: BotHandle
    description: BotDescription
    settings: Optional[BotSettings] = Field(None, description="Unset keys take their defaults.")
    model: Optional[str] = _MODEL
    effort: Optional[ReasoningLevel] = _EFFORT

    @model_validator(mode="after")
    def _says_what_it_is_for(self) -> WorkspaceBotCreateIn:
        if not self.description:
            raise ValueError(DESCRIPTION_REQUIRED)
        _refuse_kept(self.settings)
        return self


class WorkspaceBotUpdateIn(BaseModel):
    """Only the fields sent change. ``model`` and ``effort`` apply in every
    conversation of it; null returns one to the default."""

    model_config = ConfigDict(extra="forbid")

    name: Optional[BotName] = None
    handle: Optional[BotHandle] = None
    description: Optional[BotDescription] = None
    settings: Optional[BotSettings] = Field(
        None, description="The keys sent replace those stored; the rest stay."
    )
    model: Optional[str] = _MODEL
    effort: Optional[ReasoningLevel] = _EFFORT

    @model_validator(mode="after")
    def _keeps_a_description(self) -> WorkspaceBotUpdateIn:
        if "description" in self.model_fields_set and not self.description:
            raise ValueError(DESCRIPTION_REQUIRED)
        _refuse_kept(self.settings)
        return self


class WorkspaceBotMoveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workspace_id: str = Field(
        min_length=1, max_length=64, description="The shared workspace it moves to."
    )


class WorkspaceRef(BaseModel):
    workspace_id: str
    name: Optional[str] = Field(None, description="The workspace's name now.")


class WorkspaceBotOut(BotOut):
    workspace: WorkspaceRef = Field(description="The shared workspace it lives in.")
    can_edit: bool = Field(
        description="The caller may change it, its memory, move or delete it: a "
        "manager of its workspace, or its maker while they still reach it."
    )
    llm_model: Optional[str] = Field(
        None, description="The model it runs on, as its editors set it; null: the default."
    )
    reasoning_effort: Optional[str] = Field(None, description="As a thread's reasoning_effort.")


class WorkspaceBotChatOut(BaseModel):
    """The caller's private chat with a workspace bot."""

    thread_id: str
    workspace_id: str = Field(description="The workspace the chat is in: the bot's own.")


class BotCallChat(BaseModel):
    thread_id: str
    title: Optional[str] = None
    handle: Optional[str] = None
    workspace_id: str
    workspace_name: Optional[str] = None


class BotCallCaller(BaseModel):
    user_id: str
    name: Optional[str] = None


class BotCallAnswer(BaseModel):
    post_id: str
    number: int
    created_at: datetime
    text: str
    files: list[ThreadPostFile] = []


class BotCall(BaseModel):
    """A call to the bot, by a message in a group chat the caller of the
    route can open now."""

    post_id: str
    number: int
    created_at: datetime
    chat: BotCallChat
    caller: BotCallCaller
    text: str = Field(description="Empty for a call of files alone.")
    files: list[ThreadPostFile] = []
    parent_post_id: Optional[str] = Field(
        None, description="The message whose comments the call was made in."
    )
    outside: bool = Field(description="The chat is in another workspace than the bot's.")
    status: Literal["queued", "running", "answered", "failed", "dropped"] = Field(
        description="``queued`` until a turn takes it; ``dropped`` when none ever will."
    )
    answers: list[BotCallAnswer] = Field(description="The bot's messages, oldest first.")
    conversation_id: Optional[str] = Field(
        None,
        description="The thread its work ran in; null once the bot was started over, "
        "or while nothing has run.",
    )


class WorkspaceBotCallsOut(BaseModel):
    calls: list[BotCall] = Field(description="Newest first.")
    next_cursor: Optional[str] = Field(None, description="``before`` of the next older page.")


class WorkspaceBotsMayMake(BaseModel):
    workspace_ids: list[str] = Field(
        description="The shared workspaces the caller may make a bot in now."
    )


class WorkspaceBotsOut(BaseModel):
    bots: list[WorkspaceBotOut]
    may_make: WorkspaceBotsMayMake


class WorkspaceBotMemoryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(description="The whole memory file, replacing what it held.")
    workspace_id: str = Field(
        min_length=1,
        max_length=64,
        description="The workspace whose memory the editor read (the read returns it). "
        "Once the bot has moved elsewhere the write is refused (409 ``bot_moved``), so a "
        "draft of the old workspace's memory never replaces the new one's.",
    )
    modified_at: Optional[str] = Field(
        description="``modified_at`` as the read returned it, null for memory never written. "
        "Once anything was saved since, the write is refused (409 ``memory_changed``)."
    )


class WorkspaceBotMemoryOut(BaseModel):
    content: str = Field(description="Empty while nothing has been written there.")
    modified_at: Optional[str] = None
    workspace_id: str = Field(description="The workspace the memory is: the bot's own.")
