"""Request and response models for bots (``/api/v1/bots``).

A bot is a named colleague with one conversation that keeps going. Its
``reach`` decides where that conversation runs: ``all`` in the person's Home,
``workspace`` in the workspace it lives in.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal, Optional, Union

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from src.llms.reasoning import ReasoningLevel
from src.server.models.conversation import WorkspaceThreadListItem

logger = logging.getLogger(__name__)

BotReach = Literal["all", "workspace"]
#: Whose a bot is: a person's, or a shared workspace's, which lives there for
#: its people (``models/workspace_bot.py``).
BotOwnerKind = Literal["person", "workspace"]
#: Why a workspace bot listed in another workspace's group chat cannot be
#: called there: its workspace answers no other workspace's calls
#: (``outside_calls_off``, the default) or keeps its work inside it from the
#: caller (``kept_inside``), the chat's workspace keeps members' bots out
#: (``members_bots_off``), or the caller is not in the bot's workspace
#: (``not_for_you``).
BotUnavailable = Literal["outside_calls_off", "members_bots_off", "kept_inside", "not_for_you"]
WorkStyle = Literal["hand_off", "in_chat", "auto"]
ReplyStyle = Literal["messages", "one_answer"]
BotTone = Literal["brief", "warm", "formal"]

AvatarShape = Literal["pebble", "bean", "drop", "capsule", "block", "cloud", "gem", "tri"]
AvatarHue = Literal[
    "teal", "blue", "violet", "rose", "clay", "ochre", "moss", "graphite", "snow", "ink"
]
AvatarEyes = Literal["dots", "strokes", "ovals", "calm"]
AvatarAccessory = Literal[
    "none", "glasses", "headphones", "antenna", "sprout", "beanie", "cap", "bowtie", "spark", "santa", "bamboo"
]
AvatarKit = Literal["standard", "panda"]
#: Hues and accessories only the panda kit has.
PANDA_ONLY_HUES = ("snow", "ink")
PANDA_ONLY_ACCESSORIES = ("bamboo",)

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


class CharacterAvatar(BaseModel):
    """A look drawn from parts. The web draws it; nothing is stored as an image."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["character"] = "character"
    shape: AvatarShape
    hue: AvatarHue
    eyes: AvatarEyes
    accessory: AvatarAccessory = "none"
    face: bool = True
    kit: AvatarKit = "standard"

    @model_validator(mode="after")
    def _kit_parts(self) -> CharacterAvatar:
        if self.kit != "panda":
            if self.hue in PANDA_ONLY_HUES:
                raise ValueError(f"The {self.hue} hue belongs to the panda kit.")
            if self.accessory in PANDA_ONLY_ACCESSORIES:
                raise ValueError(f"The {self.accessory} accessory belongs to the panda kit.")
        return self


class PhotoAvatar(BaseModel):
    """The person's own photo. Written by the avatar upload route alone."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["photo"] = "photo"
    url: str = Field(min_length=1, max_length=2000)


BotAvatar = Annotated[Union[CharacterAvatar, PhotoAvatar], Field(discriminator="kind")]


class BotToolsSettings(BaseModel):
    """What the bot's own agent may not use; nothing off is every tool. A
    ceiling: its subagents never exceed it. A name the bot's profile does not
    have is kept and does nothing at run time, so a word turned off under one
    profile is off again when the bot goes back to it. Unknown keys are
    refused: read as nothing off, a misspelt list would turn every tool on."""

    model_config = ConfigDict(extra="forbid")

    words_off: Optional[list[str]] = Field(
        None, description="Tool words (a profile's tool_words, GET /bots/options) turned off."
    )
    switches_off: Optional[list[str]] = Field(
        None, description="Switches (a profile's switches) turned off."
    )

    @field_validator("words_off", "switches_off")
    @classmethod
    def _once_each(cls, value: Optional[list[str]]) -> Optional[list[str]]:
        return (list(dict.fromkeys(value)) or None) if value is not None else None

    def is_empty(self) -> bool:
        return not self.words_off and not self.switches_off

    def stored(self) -> Optional[dict[str, list[str]]]:
        """As ``settings.tools`` keeps it: the lists with something off, or
        None when nothing is."""
        kept = {k: v for k, v in self.model_dump().items() if v}
        return kept or None


def stored_tools(value: object) -> Optional[dict[str, list[str]]]:
    """A stored ``tools`` read field by field: each list keeps its names and
    drops anything else, and a bare name reads as a list of one, so one bad
    value never turns every tool back on. What is dropped is logged. Writes
    go through ``BotToolsSettings``, which refuses all of it."""
    if not isinstance(value, Mapping):
        if value is not None:
            logger.warning("[bots] stored tools is not an object; dropped: %r", value)
        return None
    extra = sorted(str(k) for k in value if k not in BotToolsSettings.model_fields)
    if extra:
        logger.warning("[bots] stored tools held unknown keys; dropped %s", extra)
    kept: dict[str, list[str]] = {}
    for field in BotToolsSettings.model_fields:
        names = value.get(field)
        if names is None:
            continue
        if isinstance(names, str):
            # One name written bare is that name off, not every tool on.
            names = [names]
        good = [n for n in names if isinstance(n, str)] if isinstance(names, list) else []
        if not isinstance(names, list) or len(good) != len(names):
            logger.warning("[bots] stored tools.%s held other than names; kept %s", field, good)
        if good:
            kept[field] = good
    return kept or None


class BotSettings(BaseModel):
    """How a bot works. Unknown keys are refused. A key of the look, profile,
    tone and tools sent as null goes back to its default."""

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
    avatar: Optional[BotAvatar] = Field(
        None,
        description="Its look: a character drawn from parts, or the person's photo. "
        "A client sets only a character (or null); a photo comes from "
        "POST /bots/{bot_id}/avatar. Null: the app draws one from the name.",
    )
    profile: Optional[str] = Field(
        None,
        description="A profile name from GET /bots/options. Null: the deployment's default.",
    )
    tone: Optional[BotTone] = Field(None, description="How replies read. Null: no tone line.")
    tools: Optional[BotToolsSettings] = Field(
        None, description="What is off. Null, or nothing in either list: every tool."
    )

    @field_validator("tools")
    @classmethod
    def _nothing_off_is_null(cls, value: Optional[BotToolsSettings]) -> Optional[BotToolsSettings]:
        return None if value is None or value.is_empty() else value


def settings_of(row: Mapping[str, Any]) -> BotSettings:
    """A stored bot's settings: what ``settings`` holds of the person's picks,
    unset ones at their defaults, and its ``keeps_description`` column."""
    stored = row.get("settings") or {}
    picked = {k: v for k, v in stored.items() if k in BotSettings.model_fields}
    if "tools" in picked:
        picked["tools"] = stored_tools(picked["tools"])
    picked["keeps_description"] = bool(row.get("keeps_description"))
    try:
        return BotSettings.model_validate(picked)
    except ValidationError as e:
        # A stored look or tone an older build wrote and this one no longer
        # reads is the default, not a bot the list cannot show. The web reads
        # a look part by part (``readLook``), so a look this build refuses
        # whole is still drawn from what it can.
        for error in e.errors():
            logger.warning("[bots] stored settings.%s unreadable; default used", error["loc"][0])
            picked.pop(error["loc"][0], None)
        return BotSettings.model_validate(picked)


def stored_look(settings: Optional[Mapping[str, Any]]) -> Optional[dict[str, Any]]:
    """The look a bot's stored ``settings`` hold, as every bot payload sends
    it (``avatar``), so each viewer draws anyone's bot the same; None draws
    one from its name."""
    avatar = settings_of({"settings": settings or {}}).avatar
    return avatar.model_dump() if avatar is not None else None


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


class BotProfileOption(BaseModel):
    name: str
    tool_words: list[str]
    switches: list[str]


class BotOptionsOut(BaseModel):
    profiles: list[BotProfileOption] = Field(
        description="Never empty: general at least, then the running packs' profiles."
    )
    default_profile: str = Field(description="The profile a bot with none runs under.")
    photo_upload: bool = Field(description="Whether POST /bots/{bot_id}/avatar can store a photo.")
    photo_max_bytes: int = Field(description="The largest photo it takes.")
    photo_types: list[str] = Field(description="The image types it takes, checked by their bytes.")


class BotLastMessage(BaseModel):
    """The last words of a bot's chat: its reply in the latest turn that has
    words, else what its owner sent in that turn; or its latest answer in a
    group chat, when that is newer."""

    author: Literal["bot", "user"] = Field(description="Whose words these are.")
    text: str = Field(description="Their head as one line of plain text, cut short.")
    at: datetime = Field(description="When that turn was sent, or that answer posted.")


class SharedBotInfo(BaseModel):
    """The shared workspace a workspace bot lives in, as the bot list gives
    it to someone that workspace reaches."""

    workspace_id: str
    workspace_name: Optional[str] = Field(None, description="The workspace's name now.")
    may_edit: bool = Field(
        False,
        description="The caller may change it and its memory, move or delete it "
        "(/api/v1/workspace-bots): a manager of its workspace, or its maker.",
    )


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
        "their bots. Empty while bots in shared workspaces are off, and for a "
        "workspace bot, which lives in its workspace.",
    )
    shared: Optional[SharedBotInfo] = Field(
        None,
        description="A workspace bot of a shared workspace the caller reaches. "
        "Its thread_id, conversation and last_message are the caller's own "
        "private chat with it (null before POST /api/v1/workspace-bots/{bot_id}/chat "
        "opens one); null for the caller's own bot.",
    )
    last_message: Optional[BotLastMessage] = Field(
        None, description="The last words of its chat; null before any."
    )
    last_message_pending: bool = Field(
        False,
        description="Its latest run has settled and its words are not in "
        "last_message yet; they are written just after, so read the list again "
        "shortly.",
    )
    created_at: datetime
    updated_at: datetime


class BotsOut(BaseModel):
    bots: list[BotOut]


class BotOwner(BaseModel):
    user_id: str
    name: Optional[str] = None


class BotHome(BaseModel):
    """The shared workspace a workspace bot lives in."""

    workspace_id: str
    name: Optional[str] = None


class WorkspaceBot(BaseModel):
    """A bot in a shared workspace, as its members see it."""

    bot_id: str
    name: str
    handle: str
    owner: BotOwner
    mine: bool = Field(description="The caller owns it, so may call it.")
    callable: bool = Field(
        False,
        description="The caller may call it here: theirs, one whose owner lets others call it, "
        "or a workspace bot not ``unavailable``.",
    )
    kind: BotOwnerKind = Field(
        "person",
        description="Whose bot it is: a person's, seated here, or a workspace's, which lives "
        "in ``home_workspace`` and is listed in every chat here; ``owner.name`` is then the "
        "workspace's name.",
    )
    home_workspace: Optional[BotHome] = Field(
        None, description="For a workspace bot, the shared workspace it lives in."
    )
    unavailable: Optional[BotUnavailable] = Field(
        None,
        description="For a workspace bot of another workspace, why it cannot be called here; "
        "null when it can.",
    )
    denied_by: Optional[Literal["organization", "deployment"]] = Field(
        None,
        description="For another person's bot that is not callable, who set the rule that keeps "
        "people from calling each other's bots; null when that is its owner's choice.",
    )
    added_at: datetime
    place: SeatPlace = Field(
        description="workspace: in the whole workspace; chats: in some of its chats."
    )
    chat_count: int = Field(0, description="How many chats it is in; 0 for the whole workspace.")
    avatar: Optional[BotAvatar] = Field(
        None, description="Its look, as its owner set it; null draws one from its name."
    )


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


class BotMemoryFile(BaseModel):
    key: str = Field(
        description="``open_work.md``, the bot's open work; ``memory/memory.md``, the index its "
        "conversations open with; or ``memory/<name>.md``, a file the index points to."
    )
    content: str
    modified_at: Optional[str] = None


class BotMemoryOut(BaseModel):
    """What a bot keeps for itself."""

    files: list[BotMemoryFile]
    truncated: bool = Field(False, description="There are more files than one answer lists.")


class BotMemoryFileIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    key: str = Field(min_length=1, max_length=512)
    content: str = Field(description="The whole file, replacing what it held.")
    modified_at: Optional[str] = Field(
        description="``modified_at`` as the read returned it, null for a file that is not "
        "there. Once it was saved since, the write is refused (409 ``memory_changed``)."
    )
