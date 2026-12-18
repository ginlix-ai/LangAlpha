"""Request and response models for bots (``/api/v1/bots``).

A bot is a named colleague with one conversation that keeps going. Its
``reach`` decides where that conversation runs: ``all`` in the person's Home,
``workspace`` in the workspace it lives in.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal, Optional

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from src.llms.reasoning import ReasoningLevel
from src.server.models.conversation import WorkspaceThreadListItem

BotReach = Literal["all", "workspace"]
WorkStyle = Literal["hand_off", "in_chat", "auto"]
ReplyStyle = Literal["messages", "one_answer"]

NAME_MAX = 40
DESCRIPTION_MAX = 2000
HANDLE_MAX = 24
#: Lower-case ASCII letters, digits and hyphens, starting with a letter or a
#: digit; the database holds the same check (migration 172).
HANDLE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{1,23}$")



def conversation_bot_id(row: Optional[Mapping[str, Any]]) -> Optional[str]:
    """The bot whose own conversation the thread ``row`` is; None for any
    other thread, one a bot handed work to among them."""
    if not row or bot_fields(row.get("bot_id"), row.get("bot_role"))["bot_role"] != "conversation":
        return None
    return str(row["bot_id"])


def bot_fields(bot_id: object, bot_role: Optional[str]) -> dict[str, Optional[str]]:
    """Which bot a thread is, and as what, as every thread list and search
    hit says it. The role counts only beside its bot, which a person's
    delete clears alone, the moment before it deletes the thread."""
    if bot_id is None:
        return {"bot_id": None, "bot_role": None}
    return {"bot_id": str(bot_id), "bot_role": bot_role}


def clean_name(value: str) -> str:
    name = " ".join(str(value).split())
    if not name:
        raise ValueError("Give the bot a name.")
    if len(name) > NAME_MAX:
        raise ValueError(f"A bot's name can be at most {NAME_MAX} characters.")
    return name


def clean_handle(value: str) -> str:
    handle = str(value).strip().lstrip("@").lower()
    if not HANDLE_PATTERN.match(handle):
        raise ValueError(
            f"A handle is 2 to {HANDLE_MAX} lower-case letters, digits or hyphens, "
            "starting with a letter or a digit."
        )
    return handle


#: The refusal of an empty description on a bot that does not keep its own.
DESCRIPTION_REQUIRED = "Say what the bot should do."


def clean_description(value: str) -> str:
    """Stripped and capped; empty is the caller's to allow or refuse, since
    only a bot that keeps its own description may have none."""
    description = str(value).strip()
    if len(description) > DESCRIPTION_MAX:
        raise ValueError(
            f"A bot's description can be at most {DESCRIPTION_MAX} characters."
        )
    return description


BotName = Annotated[str, AfterValidator(clean_name)]
BotHandle = Annotated[str, AfterValidator(clean_handle)]
BotDescription = Annotated[str, AfterValidator(clean_description)]


class BotSettings(BaseModel):
    """How a bot works. Unknown keys are refused."""

    model_config = ConfigDict(extra="forbid")

    work_style: WorkStyle = Field(
        "hand_off",
        description="hand_off: hands deep work to threads; in_chat: works in "
        "its own conversation; auto: decides each time.",
    )
    reply_style: ReplyStyle = Field(
        "messages",
        description="messages: replies in several short messages; one_answer: "
        "one reply per turn.",
    )
    keeps_description: bool = Field(
        False,
        description="The description is written and kept current from the "
        "conversation rather than by the person. Writing a description turns "
        "it off.",
    )


def settings_of(row: Mapping[str, Any]) -> BotSettings:
    """A stored bot's settings: what ``settings`` holds of the person's picks,
    unset ones at their defaults, and its ``keeps_description`` column."""
    stored = row.get("settings") or {}
    picked = {k: v for k, v in stored.items() if k in BotSettings.model_fields}
    picked["keeps_description"] = bool(row.get("keeps_description"))
    return BotSettings.model_validate(picked)


#: Where a bot sits in a shared workspace: the whole of it, or some chats.
SeatPlace = Literal["workspace", "chats"]


class BotSeatChat(BaseModel):
    """A chat of the workspace (a thread shared with it) the bot is in."""

    thread_id: str
    title: Optional[str] = None
    added_at: datetime


class BotSeat(BaseModel):
    """A shared workspace the bot is in, while its seats there count."""

    workspace_id: str
    workspace_name: str
    #: Its oldest seat there.
    added_at: datetime
    place: SeatPlace = Field(
        description="workspace: the whole workspace; chats: only the chats listed."
    )
    chats: list[BotSeatChat] = Field(default_factory=list)


class BotOut(BaseModel):
    bot_id: str
    name: str
    handle: str
    description: str
    reach: BotReach
    workspace_id: Optional[str] = Field(
        None,
        description="reach all: the workspace it hands work to by default; "
        "reach workspace: the workspace it lives in.",
    )
    settings: BotSettings
    thread_id: Optional[str] = Field(
        None, description="The thread its conversation runs in."
    )
    thread_workspace_id: Optional[str] = Field(
        None, description="The workspace that thread is in: Home for reach all."
    )
    conversation: Optional[WorkspaceThreadListItem] = Field(
        None,
        description="That thread as the thread lists return it, run state "
        "included. Its llm_model, reasoning_effort and fast_mode are the bot's "
        "tuning, changed with PATCH /threads/{thread_id}.",
    )
    seats: list[BotSeat] = Field(
        default_factory=list,
        description="The shared workspaces it is in, one each, while its seats "
        "there count: its owner reaches it and its managers let members bring "
        "their bots. Empty while bots in shared workspaces are off.",
    )
    created_at: datetime
    updated_at: datetime


class BotsOut(BaseModel):
    bots: list[BotOut]


class BotOwner(BaseModel):
    user_id: str
    name: Optional[str] = None


class WorkspaceBot(BaseModel):
    """A bot in a shared workspace, as its members see it."""

    bot_id: str
    name: str
    handle: str
    owner: BotOwner
    mine: bool = Field(description="The caller owns it, so may call it.")
    added_at: datetime
    place: SeatPlace = Field(
        description="workspace: in the whole workspace; chats: in some of its chats."
    )
    chat_count: int = Field(0, description="How many chats it is in; 0 for the whole workspace.")


class WorkspaceBotsOut(BaseModel):
    member_bots: bool = Field(
        description="The workspace's managers let members bring their bots; "
        "while false no bot is listed."
    )
    bots: list[WorkspaceBot]


_MODEL = Field(
    None,
    min_length=1,
    max_length=255,
    description="A model name as a thread takes one (ChatRequest.llm_model); "
    "one this user cannot run is refused with a 400 of type 'model_unavailable'.",
)
_EFFORT = Field(None, description="As a thread's reasoning_effort.")


class BotCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: BotDescription = Field(
        "", description="Empty only with settings.keeps_description."
    )
    name: BotName
    handle: BotHandle
    reach: BotReach = "all"
    workspace_id: Optional[str] = None
    settings: Optional[BotSettings] = Field(
        None, description="Unset keys take their defaults."
    )
    model: Optional[str] = _MODEL
    effort: Optional[ReasoningLevel] = _EFFORT

    @model_validator(mode="after")
    def _says_what_it_is_for(self) -> BotCreateIn:
        if not self.description and not (self.settings and self.settings.keeps_description):
            raise ValueError(DESCRIPTION_REQUIRED)
        return self


class BotUpdateIn(BaseModel):
    """Only the fields sent change. Reach does not change. A non-empty
    description sent without ``settings.keeps_description`` turns that off,
    and no change may leave the description empty while it is off. The
    model and effort are its conversation thread's, changed there
    (``PATCH /threads/{thread_id}``)."""

    model_config = ConfigDict(extra="forbid")

    name: Optional[BotName] = None
    handle: Optional[BotHandle] = None
    description: Optional[BotDescription] = None
    workspace_id: Optional[str] = Field(
        None, description="For reach all only; null clears it."
    )
    settings: Optional[BotSettings] = Field(
        None, description="The keys sent replace those stored; the rest stay."
    )


#: A kind of name the person may ask for; none is a mix.
BotNameStyle = Literal["person", "role", "playful", "mythic"]
NAME_NOTE_MAX = 120
#: How many names already shown a request may name: past every fixed list's
#: length, so a list can run out before a shown name comes back.
SHOWN_NAMES_MAX = 50


def clean_name_note(value: str) -> str:
    note = " ".join(str(value).split())
    if len(note) > NAME_NOTE_MAX:
        raise ValueError(f"A note on names can be at most {NAME_NOTE_MAX} characters.")
    return note


class BotSuggestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: BotDescription = Field(
        "",
        description="With neither this nor a note: three names from the style's "
        "fixed list, with no model call.",
    )
    note: Annotated[str, AfterValidator(clean_name_note)] = Field(
        "", description="What the person wants in a name, such as a theme or a language."
    )
    style: Optional[BotNameStyle] = Field(None, description="The kind of name; none is a mix.")
    avoid: list[Annotated[str, Field(max_length=NAME_MAX)]] = Field(
        default_factory=list,
        max_length=SHOWN_NAMES_MAX,
        description="Names already shown, none of which is suggested again.",
    )


class BotSuggestion(BaseModel):
    name: str
    handle: str


class BotSuggestOut(BaseModel):
    suggestions: list[BotSuggestion] = Field(
        default_factory=list,
        description="Up to three, each handle free for the caller; empty when "
        "no suggestion could be made.",
    )
    workspace_id: Optional[str] = Field(
        None, description="The workspace the bot's work seems to belong in, if any."
    )
