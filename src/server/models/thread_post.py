"""A group chat's messages (``/api/v1/threads/{thread_id}/posts``).

A post is a message in a shared workspace's group chat, none of which is a
turn: a member's, which may call some of their bots there, or a bot's
answer under its own name.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Annotated, Any, Literal, Mapping, Optional

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from src.server.contracts.group_chat import ANCHOR_MAX_BYTES
from src.server.database.shared_workspaces import is_holder
from src.server.models.bot import BotAvatar, BotHome, BotOwnerKind, stored_look


#: The longest post; migration 179 holds the same check.
POST_MAX = 20000
#: The most files one post carries; migration 179 holds the same check.
FILES_MAX = 10
REQUEST_KEY_MAX = 255
#: How much of a whole post a quote of it shows.
QUOTE_WHOLE_CHARS = 500
#: The longest workspace path a copy names.
PATH_MAX = 1024
#: The most bots one post calls; migration 189 holds the same check.
CALLS_MAX = 5

PostAuthorKind = Literal["member", "bot"]


class ThreadPostQuoteIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    post_id: str = Field(
        description="The post quoted: in the chat a top-level message, in comments the "
        "message or one of its comments."
    )
    text: Optional[str] = Field(
        None,
        max_length=POST_MAX,
        description="The words selected in it. Kept only when they are in the post (up to "
        "4000 characters); otherwise, or omitted, the whole post is quoted.",
    )


def _spot_anchor(value: dict[str, Any]) -> dict[str, Any]:
    """An anchor as a spot keeps it: checked by the model file comments pin
    with (``CommentAnchor``) and kept as a file comment keeps one, without
    the pictures a box may name, which live with file comments alone, and
    within :data:`ANCHOR_MAX_BYTES`. A chart's marks pin no file."""
    # Imported here: the artifacts' models reach this module through the
    # chat's, which a module-level import would close into a cycle.
    from src.server.app.artifacts.models import CommentAnchor

    if isinstance(value, dict) and value.get("kind") == "chart":
        raise ValueError("a spot is on a file, not a chart")
    try:
        anchor = CommentAnchor.model_validate(value)
    except ValidationError as e:
        first = e.errors()[0] if e.errors() else {}
        where = ".".join(str(x) for x in first.get("loc", ()))
        raise ValueError(f"anchor {where}: {first.get('msg', 'invalid')}") from None
    kept = anchor.model_dump(exclude_none=True)
    for box in kept.get("boxes") or ():
        box.pop("picture", None)
    if len(json.dumps(kept, ensure_ascii=False).encode()) > ANCHOR_MAX_BYTES:
        raise ValueError(f"an anchor holds at most {ANCHOR_MAX_BYTES} bytes")
    return kept


SpotAnchor = Annotated[dict[str, Any], AfterValidator(_spot_anchor)]


class ThreadPostSpotIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    file_id: str = Field(
        max_length=64,
        description="A file of any message or comment of the chat.",
    )
    anchor: SpotAnchor = Field(description="The place in the file, as file comments pin one.")


class ThreadPostWorkspaceFileIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = Field(
        min_length=1,
        max_length=PATH_MAX,
        description="A file in the shared workspace's folder; the message carries a copy.",
    )
    anchor: Optional[SpotAnchor] = Field(
        None, description="A place in it; the message then opens a spot on its copy."
    )


class ThreadPostIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: str = Field(
        "",
        max_length=POST_MAX,
        description="The message. May be blank only for a message of files alone.",
    )
    bot_ids: list[Annotated[str, Field(max_length=64)]] = Field(
        default_factory=list,
        description=f"The bots the post calls, at most {CALLS_MAX}, each answering on its own: "
        "the caller's in this group chat, or another member's there whose owner lets others "
        "call it (callable on the workspace's bots). Empty, the post is for everyone and no "
        "one answers it.",
    )
    bot_id: Optional[str] = Field(
        None,
        max_length=64,
        description="One bot the post calls, as pages loaded before bot_ids send it; never "
        "with bot_ids.",
    )
    join_bot: bool = Field(
        False,
        description="With bot_ids: put each of the caller's bots in this chat first when no "
        "seat of it covers the chat, in the post's own transaction. Another's bot is never "
        "put anywhere: only its owner places it.",
    )
    request_key: Optional[str] = Field(
        None,
        min_length=1,
        max_length=REQUEST_KEY_MAX,
        description="Sent again with a retry, the first post comes back and no second is made.",
    )
    parent_id: Optional[str] = Field(
        None, description="A top-level message of the chat; the post is a comment on it."
    )
    quote: Optional[ThreadPostQuoteIn] = None
    attachment_ids: list[Annotated[str, Field(max_length=64)]] = Field(
        default_factory=list,
        max_length=FILES_MAX,
        description="Uploads of the caller's (``/api/v1/attachments``), ready and sent with "
        "no message yet, in the order they show; the message takes them over.",
    )
    spot: Optional[ThreadPostSpotIn] = Field(
        None,
        description="The place in a file of the chat the message is on. Top level only: "
        "what follows it are its comments.",
    )
    workspace_file: Optional[ThreadPostWorkspaceFileIn] = Field(
        None,
        description="A top-level message carrying a copy of a workspace file, first among "
        "its files.",
    )

    @field_validator("text")
    @classmethod
    def _blank_is_none(cls, value: str) -> str:
        return value if value.strip() else ""

    @field_validator("attachment_ids")
    @classmethod
    def _once_each(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("Each file is attached once.")
        return value

    @model_validator(mode="after")
    def _words_or_files(self) -> "ThreadPostIn":
        if not self.text and not self.attachment_ids and self.workspace_file is None:
            raise ValueError("Write something or attach a file to post.")
        return self

    @model_validator(mode="after")
    def _bots_called(self) -> "ThreadPostIn":
        if self.bot_id is not None:
            if self.bot_ids:
                raise ValueError("Send bot_ids or bot_id, not both.")
            self.bot_ids = [self.bot_id]
            self.bot_id = None
        self.bot_ids = list(dict.fromkeys(self.bot_ids))
        if len(self.bot_ids) > CALLS_MAX:
            raise ValueError(f"A message calls at most {CALLS_MAX} bots.")
        if self.join_bot and not self.bot_ids:
            raise ValueError("join_bot goes with bot_ids.")
        return self

    @model_validator(mode="after")
    def _one_spot(self) -> "ThreadPostIn":
        if self.spot is not None and self.workspace_file is not None:
            raise ValueError("Send spot or workspace_file, not both.")
        if self.spot is not None and self.parent_id is not None:
            raise ValueError("A place in a file takes a message of its own, not a comment.")
        if self.workspace_file is not None:
            if self.parent_id is not None:
                raise ValueError("A workspace file goes on a message of its own, not a comment.")
            if len(self.attachment_ids) >= FILES_MAX:
                raise ValueError(f"A message carries at most {FILES_MAX} files.")
        return self


class ThreadPostAuthor(BaseModel):
    kind: PostAuthorKind
    user_id: str = Field(description="The member, or for a bot's post its owner.")
    name: Optional[str] = Field(None, description="The member's name, or the bot's.")
    bot_id: Optional[str] = Field(None, description="Null once the bot is deleted.")
    bot_name: Optional[str] = Field(None, description="The bot's name as of posting.")
    bot_handle: Optional[str] = Field(None, description="The bot's handle as of posting.")
    bot_avatar: Optional[BotAvatar] = Field(
        None,
        description="The bot's look as its owner set it now; null draws one from its name, "
        "as for a deleted bot.",
    )
    owner_name: Optional[str] = Field(
        None,
        description="For a bot's post, its owner's name: a person's, or for a workspace bot "
        "its workspace's.",
    )
    owner_kind: Optional[BotOwnerKind] = Field(
        None,
        description="For a bot's post, whose bot it is: a person's or a workspace's; null for "
        "a member's post and once the bot is deleted.",
    )
    home_workspace: Optional[BotHome] = Field(
        None, description="For a workspace bot's post, the shared workspace it lives in."
    )


class ThreadPostOwner(BaseModel):
    user_id: str
    name: Optional[str] = None
    kind: BotOwnerKind = Field(
        "person",
        description="A person, or a shared workspace whose bot it is; ``name`` is then the "
        "workspace's.",
    )
    home_workspace: Optional[BotHome] = Field(
        None, description="For a workspace bot, the shared workspace it lives in."
    )


class ThreadPostBot(BaseModel):
    bot_id: str
    name: str
    handle: str
    owner: Optional[ThreadPostOwner] = Field(
        None,
        description="Whose bot it is. Names and handles may repeat across owners, so "
        "a reader tells two bots apart by this.",
    )
    avatar: Optional[BotAvatar] = Field(
        None, description="Its look, as its owner set it; null draws one from its name."
    )


class ThreadPostFile(BaseModel):
    file_id: str
    name: str
    mime_type: str
    size: int
    workspace_path: Optional[str] = Field(
        None,
        description="Where it was put in the shared workspace's folder; null until then, "
        "which waits for the workspace to run.",
    )


class ThreadPostQuote(BaseModel):
    post_id: Optional[str] = Field(None, description="Null once the original is gone.")
    author: Optional[ThreadPostAuthor] = Field(None, description="Null once the original is gone.")
    text: str = Field(
        description="The words quoted, or the whole post's first "
        f"{QUOTE_WHOLE_CHARS} characters; empty for a post of files alone."
    )
    whole: bool
    file_names: list[str] = Field(
        default_factory=list,
        description="The original's files, in the order attached, when it is quoted whole.",
    )


class ThreadPostComments(BaseModel):
    count: int
    last_at: datetime
    last_post_id: str
    last_seq: int
    people: list[ThreadPostAuthor] = Field(
        description="Up to 3 distinct writers, most recent first."
    )


class ThreadPostFileOn(BaseModel):
    """The post a spot's file is on, which the file's routes name."""

    post_id: str
    parent_id: Optional[str] = None
    author: ThreadPostAuthor
    created_at: datetime


class ThreadPostSpot(BaseModel):
    root_post_id: str = Field(description="The message that opened the spot.")
    file: Optional[ThreadPostFile] = Field(None, description="Null once the file is gone.")
    file_on: Optional[ThreadPostFileOn] = None
    label: Optional[str] = None
    quote: Optional[str] = None
    anchor: Optional[dict[str, Any]] = Field(
        None, description="The place in the file, on the message that opened the spot only."
    )


class ThreadPost(BaseModel):
    post_id: str
    thread_id: str
    seq: int = Field(
        description="Rises with every post, in the space of the reader's seen cursor "
        "(``last_seen_run_seq``)."
    )
    number: int = Field(description="Counts the chat's posts from 1, comments included.")
    author: ThreadPostAuthor
    text: str = Field(description="Empty for a message of files alone.")
    files: list[ThreadPostFile] = Field(
        default_factory=list, description="In the order attached."
    )
    to_bots: list[ThreadPostBot] = Field(
        default_factory=list,
        description="The bots a member's post calls, in the order it names them; a deleted "
        "bot is left out.",
    )
    to_bot: Optional[ThreadPostBot] = Field(
        None,
        description="Deprecated, for pages loaded before to_bots: the first of to_bots, or null.",
    )
    created_at: datetime
    parent_id: Optional[str] = Field(None, description="For a comment, the message it is on.")
    quote: Optional[ThreadPostQuote] = None
    comments: Optional[ThreadPostComments] = Field(
        None, description="On a top-level message with comments, their summary."
    )
    spot: Optional[ThreadPostSpot] = Field(
        None, description="For a message that opened a spot on a file, or a comment on one."
    )

    @model_validator(mode="after")
    def _first_called(self) -> "ThreadPost":
        # Kept for one release: a page loaded before to_bots reads to_bot.
        self.to_bot = self.to_bots[0] if self.to_bots else None
        return self


class ThreadSpotsOut(BaseModel):
    posts: list[ThreadPost] = Field(
        description="Each message that opened one on the file and its comments, oldest first."
    )


class UnseenComments(BaseModel):
    post_id: str = Field(description="The top-level message the comments are on.")
    count: int
    first_seq: int


class ThreadPostsOut(BaseModel):
    #: Oldest first.
    posts: list[ThreadPost]
    has_more: bool = Field(description="Older posts are left to read, before the first of these.")
    unseen_comments: list[UnseenComments] = Field(
        default_factory=list,
        description="Messages with comments by others past the reader's seen cursor, oldest "
        "first, at most 20; only on the newest page.",
    )


class ThreadPostCallRefusal(BaseModel):
    type: str = Field(description="The refusal's type, as the turn's admission gave it.")
    message: str = Field(description="What to tell the caller, in English.")


class ThreadPostCall(BaseModel):
    """A call its bot has yet to finish with, or for its caller alone, one
    its turn was refused for."""

    post_id: str
    answered_in: Optional[str] = Field(
        None, description="The message whose comments it is answered in; null for the chat itself."
    )
    bot: ThreadPostBot
    state: Literal["working", "waiting", "refused"] = Field(
        description="``waiting`` while the bot waits on its owner, in its own chat; "
        "``refused`` for a call to a workspace bot that the caller's own "
        "account could not run (``refusal`` says why), which only the caller is shown and "
        "which is over."
    )
    since: datetime
    refusal: Optional[ThreadPostCallRefusal] = None


class ThreadPostCallsOut(BaseModel):
    #: Oldest first.
    calls: list[ThreadPostCall]


class ThreadCommentsOut(BaseModel):
    post: ThreadPost = Field(description="The message the comments are on.")
    #: Oldest first.
    posts: list[ThreadPost]
    has_more: bool = Field(
        description="Older comments are left to read, before the first of these."
    )


def _look(look: Any) -> Optional[dict[str, Any]]:
    """A bot's look as a read selects it (``settings->'avatar'``), checked
    as its owner's own list reads it."""
    return stored_look({"avatar": look}) if look is not None else None


def _home(row: Mapping[str, Any], prefix: str = "") -> Optional[BotHome]:
    """A workspace bot's workspace off a row's ``home_workspace_id`` and
    ``home_workspace_name``; None for a person's bot."""
    workspace_id = row.get(f"{prefix}home_workspace_id")
    if not workspace_id:
        return None
    return BotHome(workspace_id=str(workspace_id), name=row.get(f"{prefix}home_workspace_name"))


def post_author(row: Mapping[str, Any], prefix: str = "") -> ThreadPostAuthor:
    """The writer of a post read as ``database.thread_posts`` reads it, its
    columns under ``prefix`` (``quote_`` for the quoted post's)."""
    bot = row[f"{prefix}author_kind"] == "bot"
    home = _home(row, f"{prefix}bot_") if bot else None
    # A workspace bot's post names its home only where the read may
    # (``thread_posts.home_workspace_sql``); it is still the workspace's.
    workspace_bot = home is not None or (bot and is_holder(row[f"{prefix}user_id"]))
    return ThreadPostAuthor(
        kind=row[f"{prefix}author_kind"],
        user_id=row[f"{prefix}user_id"],
        name=row.get(f"{prefix}bot_name") if bot else row.get(f"{prefix}user_name"),
        bot_id=row.get(f"{prefix}bot_id") if bot else None,
        bot_name=row.get(f"{prefix}bot_name") if bot else None,
        bot_handle=row.get(f"{prefix}bot_handle") if bot else None,
        bot_avatar=_look(row.get(f"{prefix}bot_look")) if bot else None,
        owner_name=(home.name if home else row.get(f"{prefix}user_name")) if bot else None,
        owner_kind=("workspace" if workspace_bot else "person") if bot else None,
        home_workspace=home,
    )


def _quote(row: Mapping[str, Any]) -> Optional[ThreadPostQuote]:
    words = row.get("quote_text")
    gone = row.get("quote_post_id") is None
    if gone and words is None:
        return None
    if words is not None:
        text = words
    else:
        text = (row.get("quote_post_text") or "").strip()
        if len(text) > QUOTE_WHOLE_CHARS:
            text = text[: QUOTE_WHOLE_CHARS - 1].rstrip() + "…"
    return ThreadPostQuote(
        post_id=row.get("quote_post_id"),
        author=None if gone else post_author(row, "quote_"),
        text=text,
        whole=words is None,
        file_names=list(row.get("quote_file_names") or ()) if words is None and not gone else [],
    )


def post_files(row: Mapping[str, Any]) -> list[ThreadPostFile]:
    """A post's files as ``database.thread_posts`` reads them, in order."""
    return [ThreadPostFile(**f) for f in row.get("files") or ()]


def post_comments(summary: Optional[Mapping[str, Any]]) -> Optional[ThreadPostComments]:
    """A message's comment line from ``database.thread_posts.comment_summaries``."""
    if not summary:
        return None
    return ThreadPostComments(
        count=summary["count"],
        last_at=summary["last_at"],
        last_post_id=summary["last_post_id"],
        last_seq=summary["last_seq"],
        people=[post_author(p) for p in summary.get("people") or ()],
    )


def post_spot(row: Mapping[str, Any]) -> Optional[ThreadPostSpot]:
    """The spot a post read as ``database.thread_posts`` reads it opened or
    comments on, named as a file comment's pin is shown to people."""
    from src.server.services.artifacts.comments import shown_anchor

    root = row.get("spot_root_id")
    if not root:
        return None
    anchor = row.get("spot_anchor")
    if isinstance(anchor, str):
        anchor = json.loads(anchor)
    anchor = anchor if isinstance(anchor, dict) else {}
    return ThreadPostSpot(
        root_post_id=root,
        file=ThreadPostFile(
            file_id=row["spot_file_id"],
            name=row["spot_file_name"],
            mime_type=row["spot_file_mime_type"],
            size=row["spot_file_size"],
            workspace_path=row.get("spot_file_workspace_path"),
        )
        if row.get("spot_file_id")
        else None,
        file_on=ThreadPostFileOn(
            post_id=row["spot_on_post_id"],
            parent_id=row.get("spot_on_parent_id"),
            author=post_author(row, "spot_on_"),
            created_at=row["spot_on_created_at"],
        )
        if row.get("spot_on_post_id")
        else None,
        label=shown_anchor(anchor, "label"),
        quote=shown_anchor(anchor, "quote"),
        anchor=anchor if row.get("spot_opens") else None,
    )


def called_bot(row: Mapping[str, Any]) -> Optional[ThreadPostBot]:
    """A bot a post calls, as ``database.thread_posts`` reads each of
    ``to_bots`` (and an open call its bot); None once deleted."""
    if not row.get("bot_id") or row.get("name") is None:
        return None
    owner_id = row.get("owner_id")
    home = _home(row)
    # A workspace bot whose home the read may not name (it moved since the
    # call) is named by no workspace: its holder's name is one's too.
    workspace_bot = home is not None or is_holder(owner_id)
    return ThreadPostBot(
        bot_id=row["bot_id"],
        name=row["name"],
        handle=row["handle"],
        avatar=_look(row.get("look")),
        owner=ThreadPostOwner(
            user_id=owner_id,
            name=home.name if home else None if workspace_bot else row.get("owner_name"),
            kind="workspace" if workspace_bot else "person",
            home_workspace=home,
        )
        if owner_id
        else None,
    )


def called_bots(row: Mapping[str, Any]) -> list[ThreadPostBot]:
    """The bots a post calls, off its row's ``to_bots``, in its order."""
    return [b for b in map(called_bot, row.get("to_bots") or ()) if b is not None]


def thread_post(
    row: Mapping[str, Any], comments: Optional[Mapping[str, Any]] = None
) -> ThreadPost:
    """A post as ``database.thread_posts`` reads its row, with its comments'
    summary when it has one."""
    return ThreadPost(
        post_id=row["post_id"],
        thread_id=row["thread_id"],
        seq=row["post_seq"],
        number=row["number"],
        author=post_author(row),
        text=row["text"],
        files=post_files(row),
        to_bots=called_bots(row),
        created_at=row["created_at"],
        parent_id=row.get("parent_id"),
        quote=_quote(row),
        comments=None if row.get("parent_id") else post_comments(comments),
        spot=post_spot(row),
    )
