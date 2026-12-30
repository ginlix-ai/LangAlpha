"""The owner's artifact routes' request and response shapes."""

from __future__ import annotations

import base64
import binascii
import re
from datetime import datetime
from typing import Annotated, Any, Literal

from chartkit.schema import (
    DRAWING_TYPES,
    ELEMENT_ID_PATTERN,
    LAYER_ID_PATTERN,
    MAX_TITLE,
    LayerTime,
    Title,
    parse_time,
)
from fastapi.exceptions import RequestValidationError
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    field_serializer,
    model_serializer,
    BeforeValidator,
    field_validator,
    model_validator,
)

from src.server.database.artifacts import RecordKind, Shown, one_line
from src.server.database.artifacts.comments import (
    DRIVE_PICTURE_NAME,
    PICTURE_PATH,
    CommentPicture,
    picture_type,
)
from src.server.models.bot import BotAvatar
from src.server.services.artifacts import snapshot
from src.server.utils.pg_sanitize import uuid_text

_SHA256 = re.compile(r"[0-9a-f]{64}")

ThreadId = Annotated[str, AfterValidator(uuid_text)]


# --- records -----------------------------------------------------------------


class ArtifactVersionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    seq: int
    entry_path: str
    origin: Literal["owner", "keep_updated", "legacy"]
    title: str | None
    label: str | None
    byte_len: int
    published_at: datetime


#: Who a file's link opens to: anyone with it, members of the owner's
#: organization, or members of one team of it.
SharedAudience = Literal["public", "organization", "team"]


class AudienceTeam(BaseModel):
    id: str
    name: str


class DrivePlace(BaseModel):
    """Where a Drive link's file is."""

    space_id: str
    #: The folder the space shows as, which its routes take.
    space: str
    entry_id: str


class ArtifactResponse(BaseModel):
    artifact_id: str
    kind: RecordKind
    code: str
    url: str
    #: Null for a Drive link, which is in a space (``drive``).
    workspace_id: str | None
    #: A file's workspace-relative path, a chart's id (``SYMBOL:timeframe``),
    #: a Drive file's entry id on its comment record, and on its link its path
    #: in its space.
    path: str
    name: str
    shared: bool
    shared_at: datetime | None
    #: Moves on every share and unshare; sent back in ``LinkShown``.
    revision: int
    keep_updated: bool
    #: Kept for the owner (their dashboard): versions without sharing.
    kept: bool = False
    #: The newest version, what the owner's views open.
    latest_seq: int
    #: The version visitors see, which a kept record's turns can leave behind
    #: ``latest_seq``; 0 when none is shared.
    shared_seq: int = 0
    bound_thread_id: str | None
    open_comments: int
    unread: int
    #: Every comment, resolved ones too: a chart's record is made before its
    #: first comment, so having one does not say there is anything to list.
    comment_count: int
    created_at: datetime
    #: A link shared before versions whose files are past the caps: visitors
    #: get a 404 until the owner publishes.
    legacy_refused: Literal["too_many_files", "too_many_bytes"] | None = None
    audience: SharedAudience = "public"
    #: The team it opens to, with ``team``. The name is null where the caller
    #: is not in that team.
    team_id: str | None = None
    team_name: str | None = None
    #: The audiences the caller may choose now; a team is one of ``teams``.
    audiences: list[Literal["public", "organization"]] = Field(
        default_factory=lambda: ["public"]
    )
    teams: list[AudienceTeam] = Field(default_factory=list)
    drive: DrivePlace | None = None


class LinkAudience(BaseModel):
    audience: SharedAudience
    #: The team, with ``team`` alone.
    team_id: str | None = Field(default=None, min_length=1, max_length=255)

    @model_validator(mode="after")
    def _team(self) -> LinkAudience:
        if (self.audience == "team") != (self.team_id is not None):
            raise ValueError("name a team with the team audience, and only then")
        return self

    @property
    def stored(self) -> tuple[str | None, str | None]:
        """The record's ``audience`` and ``audience_team_id``."""
        return None if self.audience == "public" else "organization", self.team_id


class LinkShown(LinkAudience):
    """The link as the page that asks shows it. Absent from a tab on the
    previous build, which acts unchecked as it did."""

    revision: int

    def as_record(self) -> Shown:
        return Shown(self.revision, *self.stored)


class AudienceRequest(LinkAudience):
    shown: LinkShown | None = None


class ArtifactLookupResponse(BaseModel):
    artifact: ArtifactResponse | None


class ChartRecordsResponse(BaseModel):
    charts: list[ArtifactResponse]


#: Room for a symbol, a colon and a timeframe; ``normalize_chart_id`` judges it.
CHART_ID_CHARS = 64


class ArtifactPathRequest(BaseModel):
    """A file's path, a chart's id or a Drive file's entry id, exactly one:
    the body that makes a record, and the query that finds one."""

    path: str | None = Field(default=None, min_length=1, max_length=4096)
    chart: str | None = Field(
        default=None,
        min_length=1,
        max_length=CHART_ID_CHARS,
        description="A chart's id, SYMBOL:timeframe, in place of a path.",
    )
    drive: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="A Drive file's entry id, in place of a path, on the caller's Home.",
    )

    @model_validator(mode="after")
    def _one(self) -> ArtifactPathRequest:
        if sum(v is not None for v in (self.path, self.chart, self.drive)) != 1:
            raise ValueError("name one of a path, a chart or a Drive file")
        return self


class KeepUpdatedRequest(BaseModel):
    keep_updated: bool
    #: Checked when it is turned on, which sends out what changed since.
    shown: LinkShown | None = None


class LeftOutRequest(BaseModel):
    #: The column's limit (``served_paths.may_be_artifact``).
    path: str = Field(min_length=1, max_length=1024)
    left_out: bool


class BindRequest(BaseModel):
    thread_id: ThreadId


class ArtifactThreadResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    thread_id: str
    title: str | None
    workspace_id: str
    usable: bool
    home: bool


class DefaultDestination(BaseModel):
    rule: Literal["bound", "bot", "beside", "creator", "worked", "new"]
    thread: ArtifactThreadResponse | None
    workspace_id: str


class DestinationBotResponse(BaseModel):
    """A bot comments may go to; ``thread_id`` is its own conversation, which
    a binding names to assign it the file."""

    bot_id: str
    name: str
    handle: str
    avatar: BotAvatar | None = None
    thread_id: str
    #: ``file`` for the bot that made it, ``work`` for the one that handed off
    #: the work it came from.
    made: Literal["file", "work"] | None = None


class DestinationsResponse(BaseModel):
    default: DefaultDestination
    #: Where comments go once the file is unbound; ``default`` when it is not bound.
    automatic: DefaultDestination
    bound: ArtifactThreadResponse | None
    beside: ArtifactThreadResponse | None
    creator: ArtifactThreadResponse | None
    #: A Drive file's: the thread that last worked on it, where the caller
    #: may still send its comments; null for any other record.
    worked: ArtifactThreadResponse | None = None
    #: The caller's bots that can take the comments, in the order menus list
    #: them: the one that made it, the one beside, then the latest active.
    bots: list[DestinationBotResponse] = Field(default_factory=list)
    #: The Home a new Chief of Staff thread may take a comment in: the
    #: owner's, for a file or a Drive file the caller owns. Null for a chart,
    #: whose comments stay with its workspace, and for a member of a shared
    #: workspace, whose Home is not the owner's.
    home_workspace_id: str | None = None


class PickableThreadResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    thread_id: str
    title: str | None
    workspace_id: str
    workspace_name: str
    home: bool
    updated_at: datetime


class DestinationThreadsResponse(BaseModel):
    threads: list[PickableThreadResponse]


class ShareFileEntryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    path: str
    #: Null for a left-out file nothing could probe (``ManifestEntry.size``).
    size: int | None
    reason: str
    #: The owner may leave it out (a link, a guess, a load no report names now).
    optional: bool = False


class DriftResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    added: list[str]
    removed: list[str]
    changed: list[str]


class ShareCapResponse(BaseModel):
    code: Literal["too_many_files", "too_many_bytes"]
    limit: int


class StatusResponse(BaseModel):
    latest_seq: int
    #: Null past a cap, when nothing was read: as for the page's code.
    live_sha256: str | None
    #: The page's code as this list was read (``Snapshot.page_sha256``), which
    #: a publish sends back.
    page_sha256: str | None
    files: list[ShareFileEntryResponse]
    #: What the owner left out and the page still names, to offer back.
    left_out: list[ShareFileEntryResponse]
    total_size: int
    changed: bool | None
    drift: DriftResponse | None
    #: The cap the list crossed, which a publish refuses until the owner leaves
    #: out enough; ``files`` then stops at the file that crossed it.
    over_cap: ShareCapResponse | None = None
    #: What the files load from the root of the origin, as written, which no
    #: view of them serves: a warning, never part of the list.
    root_refs: list[str] = []
    #: At least one file in this repair check also appears on another shared
    #: link with Keep updated on. No other link or file names leave the check.
    shared_on_other_auto_link: bool = False


def _label(value: str | None) -> str | None:
    """The owner's own note: refused past the column's limit, never clipped,
    unlike a title read off a file."""
    if value is None:
        return None
    text = one_line(value)
    if not text:
        return None
    if len(text) > 200:
        raise ValueError("a label is at most 200 characters")
    return text


#: As many as a page's bridge reports. Past the version cap the walk refuses the
#: list with that reason, which the review shows, rather than this refusing it.
_MAX_LOADED = 500
#: A path the column holds (``served_paths.may_be_artifact``), refused here
#: rather than folded on the event loop and dropped after.
LoadedPath = Annotated[str, Field(max_length=1024)]


class StatusRequest(BaseModel):
    #: What the live page reported loading. It only ever adds to the list the
    #: owner reviews, so a page that lies shows the owner a file, nothing more.
    loaded: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)
    #: What an earlier document of the page loaded in this tab and the one now
    #: has not: kept, as a load the record remembers is, and the owner's to
    #: leave out.
    earlier: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)


class KeptRequest(BaseModel):
    kept: bool
    #: What the open page reported loading, as a publish sends it: a file it
    #: fetches by a path built in code is named by nothing else.
    loaded: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)
    earlier: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)


class PublishRequest(BaseModel):
    #: The paths the owner reviewed, from ``status``.
    files: list[str] = Field(min_length=1, max_length=snapshot.MAX_VERSION_FILES * 2)
    label: Annotated[str | None, AfterValidator(_label)] = None
    keep_updated: bool | None = None
    #: The same report the reviewed list was read with.
    loaded: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)
    earlier: list[LoadedPath] = Field(default_factory=list, max_length=_MAX_LOADED)
    #: ``StatusResponse.page_sha256`` of the reviewed list. Absent from a tab on
    #: the previous build, which publishes unchecked as it did.
    page_sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")] | None = None
    shown: LinkShown | None = None


class PublishResponse(BaseModel):
    artifact: ArtifactResponse
    version: ArtifactVersionResponse
    cut: bool


class ArtifactGrantResponse(BaseModel):
    #: Joined with ``v/<seq>/<entry path>``. Absolute on the artifact's own
    #: origin when ``isolated``, else a path on the API origin.
    base: str
    expires_in: int
    isolated: bool


# --- comments ----------------------------------------------------------------


def _whole_pairs(value: Any) -> Any:
    """Half a surrogate pair gets through the request's JSON parser, from a page
    or a cut in its words, and is no string to validate or store."""
    if isinstance(value, str):
        return value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    if isinstance(value, dict):
        return {k: _whole_pairs(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_whole_pairs(v) for v in value]
    return value


def _comment_text(value: str) -> str:
    # A NUL cannot be stored in TEXT; anything else is the owner's own words.
    value = value.replace("\x00", "").strip()
    if not value:
        raise ValueError("a comment needs words")
    return value


CommentText = Annotated[
    str,
    BeforeValidator(_whole_pairs),
    Field(max_length=8000),
    AfterValidator(_comment_text),
]


def _anchor_text(limit: int):
    return Field(default=None, max_length=limit)


#: Every part of an anchor: nothing it does not name, and only finite
#: numbers. A body is read by Python's JSON, which takes a raw ``NaN`` or
#: ``Infinity``, and none of them places anything or can be stored as JSONB.
_ANCHOR_CONFIG = ConfigDict(extra="forbid", allow_inf_nan=False)


class AnchorPoint(BaseModel):
    """Where on the anchored element the pin sits, for drawing it again."""

    model_config = _ANCHOR_CONFIG
    x: float
    y: float


def _ascending(v: str) -> str:
    first, _, last = v.partition("-")
    if last and int(last) < int(first):
        raise ValueError(f"lines {v} run backwards")
    return v


#: 1-based source lines, one or a span running forwards: "7", "14-15".
SourceLines = Annotated[
    str,
    Field(max_length=15, pattern=r"^[1-9][0-9]{0,6}(-[1-9][0-9]{0,6})?$"),
    AfterValidator(_ascending),
]


class AreaElement(BaseModel):
    """One element of an area, named as an element anchor names it, or a
    Markdown block as a block anchor names it."""

    model_config = _ANCHOR_CONFIG
    lines: SourceLines | None = None
    path: str | None = _anchor_text(1000)
    label: str | None = _anchor_text(300)
    quote: str | None = _anchor_text(2000)

    @model_validator(mode="after")
    def _findable(self) -> AreaElement:
        if not (self.path or self.quote or self.lines):
            raise ValueError("an area's element needs a path, a quote or lines")
        return self


_MAX_COL = 16384
_MAX_ROW = 1048576


class CellRange(BaseModel):
    """A range of a sheet's cells and the values it showed, in reading order."""

    model_config = _ANCHOR_CONFIG
    range: str = Field(
        max_length=32,
        pattern=r"^[A-Z]{1,3}[1-9][0-9]{0,6}(:[A-Z]{1,3}[1-9][0-9]{0,6})?$",
    )
    values: str | None = _anchor_text(2000)

    @field_validator("range")
    @classmethod
    def _on_a_sheet(cls, v: str) -> str:
        """Within a sheet's bounds (XFD, row 1048576), where a viewer can find it."""
        for cell in v.split(":"):
            letters = cell.rstrip("0123456789")
            col = 0
            for ch in letters:
                col = col * 26 + ord(ch) - 64
            if col > _MAX_COL or int(cell[len(letters) :]) > _MAX_ROW:
                raise ValueError(f"{cell} is past a sheet's last cell")
        return v


class AreaRect(BaseModel):
    """Where an area sat, as fractions of the document's scroll size, or where
    a PDF's selected words sat, as fractions of their page. It only tells
    apart places whose words read the same, so the agent is never shown it."""

    model_config = _ANCHOR_CONFIG
    x: float = Field(ge=0, le=1)
    y: float = Field(ge=0, le=1)
    w: float = Field(ge=0, le=1)
    h: float = Field(ge=0, le=1)


#: A box's picture: a file in the workspace's comments folder, or the name a
#: Drive comment's picture is kept under, which only the server writes.
_BOX_PICTURE = f"(?:{PICTURE_PATH})|(?:{DRIVE_PICTURE_NAME})"


class RegionBox(BaseModel):
    """A box drawn on an image or a PDF page, as fractions of it from its
    top-left; a click is a box of no size, a point. ``quote`` is the words
    the page shows inside it, in reading order, where the viewer read them.
    ``picture`` is the image of the box written for the agent, absent for a
    point or where it could not be written."""

    model_config = _ANCHOR_CONFIG
    page: int | None = Field(default=None, ge=1, le=100_000)
    x: float = Field(ge=0, le=1)
    y: float = Field(ge=0, le=1)
    w: float = Field(ge=0, le=1)
    h: float = Field(ge=0, le=1)
    quote: str | None = _anchor_text(2000)
    picture: str | None = Field(default=None, pattern=_BOX_PICTURE)

    @model_validator(mode="after")
    def _on_its_surface(self) -> RegionBox:
        # Rounded on the way in, so a box at the edge may pass it by a hair.
        if self.x + self.w > 1.001 or self.y + self.h > 1.001:
            raise ValueError("a box runs past the edge it is drawn on")
        if (self.w == 0) != (self.h == 0):
            raise ValueError("a box has a width and a height, a point neither")
        if self.w == 0 and self.picture:
            raise ValueError("a point has no picture")
        if self.w == 0 and self.quote:
            raise ValueError("a point has no quote")
        return self


#: Past any price a chart plots, and short of the digits a huge one would
#: print where the agent reads it back.
MarkPrice = Annotated[float, Field(ge=-1e12, le=1e12)]


class ChartRegionMark(BaseModel):
    """A span of a chart's time and price. ``picture`` is the chart cut to it,
    written for the agent where it could be."""

    model_config = _ANCHOR_CONFIG
    type: Literal["region"]
    start: LayerTime
    end: LayerTime
    low: MarkPrice
    high: MarkPrice
    picture: str | None = Field(default=None, pattern=PICTURE_PATH)

    @model_validator(mode="after")
    def _forwards(self) -> ChartRegionMark:
        if parse_time(self.end) < parse_time(self.start):
            raise ValueError("a region ends before it starts")
        if self.high < self.low:
            raise ValueError("a region's high is below its low")
        return self


class ChartPointMark(BaseModel):
    """A click on an empty part of the chart: a time and a price."""

    model_config = _ANCHOR_CONFIG
    type: Literal["point"]
    time: LayerTime
    price: MarkPrice


ElementKind = Literal["series", "level", "marker", "regime", "drawing", "alert"]


class ChartElementMark(BaseModel):
    """One element of a layer the agent drew, named as the layer names it,
    with where the user clicked on it. ``index`` is its place in that kind's
    list, which finds it when it has no id or name."""

    model_config = _ANCHOR_CONFIG
    type: Literal["element"]
    layer: Annotated[str, Field(pattern=LAYER_ID_PATTERN)]
    layer_title: Title
    element_kind: ElementKind
    element_type: str | None = None
    element_id: Annotated[str, Field(pattern=ELEMENT_ID_PATTERN)] | None = None
    element_name: str | None = Field(default=None, min_length=1, max_length=MAX_TITLE)
    index: int = Field(ge=0, le=100_000)
    time: LayerTime
    price: MarkPrice

    @model_validator(mode="after")
    def _drawing_type(self) -> ChartElementMark:
        # The type is how a drawing is named back to the agent; nothing else has one.
        if self.element_kind == "drawing":
            if self.element_type not in DRAWING_TYPES:
                raise ValueError(
                    f"a drawing's type is one of {', '.join(DRAWING_TYPES)}"
                )
        elif self.element_type is not None:
            raise ValueError(f"a {self.element_kind} has no element_type")
        return self


ChartMark = Annotated[
    ChartRegionMark | ChartPointMark | ChartElementMark,
    Field(discriminator="type"),
]


_SPOT_FIELDS = frozenset({"path", "label", "quote", "prefix", "suffix", "detail"})
#: What each kind may carry beyond ``kind`` and ``point``: only what its
#: rendering reads, so nothing stored is left out of what the agent is shown,
#: but for ``point`` and ``rect``, kept to draw the spot again.
_KIND_FIELDS: dict[str, frozenset[str]] = {
    "element": _SPOT_FIELDS,
    "named": _SPOT_FIELDS,
    "text": _SPOT_FIELDS | {"lines", "page", "rect"},
    "area": _SPOT_FIELDS | {"elements", "count", "rect"},
    "block": frozenset({"lines", "label", "quote"}),
    "cells": frozenset({"sheet", "ranges"}),
    "region": frozenset({"boxes"}),
    "chart": frozenset({"marks"}),
}
_KIND_REQUIRES = {
    "block": "lines",
    "cells": "ranges",
    "area": "elements",
    "region": "boxes",
    "chart": "marks",
}
_KIND_FIELDS_ALL = sorted(frozenset().union(*_KIND_FIELDS.values()))


class CommentAnchor(BaseModel):
    """What the owner pinned on the live file, so it can be found again after
    the file changes, or the marks they made on a chart. Every text field was
    read off the file or the chart's layers; the comment's own path names the
    file or the chart."""

    model_config = _ANCHOR_CONFIG

    @model_validator(mode="before")
    @classmethod
    def _storable_text(cls, value: Any) -> Any:
        return _whole_pairs(value)

    #: A clicked element, a text selection, a spot the file names itself, an
    #: area dragged around several elements, a Markdown block, cells of a
    #: sheet, boxes on an image or a PDF's pages, or marks on a chart.
    kind: Literal[
        "element", "text", "named", "area", "block", "cells", "region", "chart"
    ]
    #: The source lines a block, or selected words, are on.
    lines: SourceLines | None = None
    #: The PDF page selected words are on.
    page: int | None = Field(default=None, ge=1, le=100_000)
    #: A CSS path from the nearest ancestor with an id.
    path: str | None = _anchor_text(1000)
    #: A short name for the spot, from the file or its nearest heading.
    label: str | None = _anchor_text(300)
    #: The selected words, or the element's text as it showed.
    quote: str | None = _anchor_text(2000)
    #: The words around a selection, to find it again.
    prefix: str | None = _anchor_text(200)
    suffix: str | None = _anchor_text(200)
    #: What a named spot's file says about it.
    detail: str | None = _anchor_text(1000)
    point: AnchorPoint | None = None
    #: An area's elements in document order, ``count`` of them in all, and
    #: where it sat. The label names its parts. Each part is listed, picked
    #: or dragged around, so the agent reads every one it is asked to change;
    #: a drag over 64 counts the rest.
    elements: list[AreaElement] | None = Field(default=None, max_length=64)
    count: int | None = Field(default=None, ge=1, le=500)
    rect: AreaRect | None = None
    #: The cells' sheet, absent for a CSV, and each range picked.
    sheet: str | None = _anchor_text(300)
    ranges: list[CellRange] | None = Field(default=None, min_length=1, max_length=64)
    #: The boxes or points picked, in the order they were.
    boxes: list[RegionBox] | None = Field(default=None, min_length=1, max_length=64)
    #: A chart's regions, points and layer elements, in the order picked.
    marks: list[ChartMark] | None = Field(default=None, min_length=1, max_length=64)

    @model_validator(mode="after")
    def _kind_fields(self) -> CommentAnchor:
        allowed = _KIND_FIELDS[self.kind]
        stray = [
            f
            for f in _KIND_FIELDS_ALL
            if f not in allowed and getattr(self, f) is not None
        ]
        if stray:
            raise ValueError(f"a {self.kind} anchor has no {', '.join(stray)}")
        needed = _KIND_REQUIRES.get(self.kind)
        if needed and not getattr(self, needed):
            raise ValueError(f"a {self.kind} anchor names its {needed}")
        if self.kind == "chart" and self.point is not None:
            # Each mark says where it sits on the chart; there is no file to pin.
            raise ValueError("a chart anchor has no point")
        if self.kind == "area":
            # One element is that element's comment; the file sends it as one.
            if len(self.elements) < 2:
                raise ValueError("an area holds at least two elements")
            if self.count is None or self.count < len(self.elements):
                raise ValueError("an area counts at least the elements it lists")
        if self.kind == "region":
            # An image has no pages, a PDF's every box is on one.
            if len({box.page is None for box in self.boxes}) > 1:
                raise ValueError("a region's boxes are all on pages or none is")
        return self


class CommentMessageResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    message_id: str
    seq: int
    author: Literal["user", "agent"]
    body: str
    sent_at: datetime | None
    request_key: str | None
    #: An owner's message: the thread a send carried it to. An agent's: the
    #: thread it answered from.
    thread_id: str | None
    created_at: datetime
    #: In a shared workspace, the member who wrote a person's message and
    #: their name. Left out of the answer otherwise, so a personal
    #: workspace's comments read as they always have.
    written_by: str | None = None
    written_by_name: str | None = None

    @model_serializer(mode="wrap")
    def _writer_only_when_named(self, handler: Any) -> dict[str, Any]:
        out = handler(self)
        if self.written_by is None:
            out.pop("written_by", None)
            out.pop("written_by_name", None)
        return out


class CommentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    comment_id: str
    artifact_id: str
    kind: RecordKind
    number: int
    #: A file's path, or a chart's id.
    path: str
    #: Null on a chart.
    file_sha256: str | None
    title: str | None
    anchor: CommentAnchor
    status: Literal["open", "resolved"]
    delivery: Literal["note", "queued", "sent"]
    thread_id: str | None
    thread_title: str | None
    thread_archived: bool
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None
    messages: list[CommentMessageResponse]
    read_through: int
    unread: int
    thread_hidden: bool = False

    @model_serializer(mode="wrap")
    def _hidden_only_when_so(self, handler: Any) -> dict[str, Any]:
        out = handler(self)
        if not self.thread_hidden:
            out.pop("thread_hidden", None)
        return out

    @field_serializer("anchor")
    def _stored_shape(self, anchor: CommentAnchor) -> dict[str, Any]:
        # Rows hold the anchor without its unset fields, and the page reads
        # absent keys, so the typed model must not print them as nulls.
        return anchor.model_dump(exclude_none=True)


class QueuedCommentResponse(CommentResponse):
    """On a Drive file, ``path`` is its path in its space now."""

    workspace_id: str
    entry_id: str | None = None


class CommentListResponse(BaseModel):
    comments: list[CommentResponse]


class QueuedCommentListResponse(BaseModel):
    comments: list[QueuedCommentResponse]


def _sha256(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip().lower()
    if not _SHA256.fullmatch(value):
        raise ValueError("a sha256 is 64 hex characters")
    return value


_PICTURE_MAX_BYTES = 1024 * 1024
_PICTURES_MAX_BYTES = 8 * 1024 * 1024
# The base64 of the largest picture, and of the most a comment keeps (each of
# its 64 padded on its own), so a longer string, or more of them, is refused
# unread.
_PICTURE_MAX_CHARS = 4 * -(-_PICTURE_MAX_BYTES // 3)
_PICTURES_MAX_CHARS = 4 * -(-_PICTURES_MAX_BYTES // 3) + 4 * 64


def _picture_bytes(value: Any) -> bytes:
    if not isinstance(value, str):
        raise ValueError("a picture is base64")
    if len(value) > _PICTURE_MAX_CHARS:
        raise ValueError("a picture is at most 1 MiB")
    try:
        data = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("a picture is base64") from None
    if len(data) > _PICTURE_MAX_BYTES:
        raise ValueError("a picture is at most 1 MiB")
    picture_type(data)
    return data


class BoxPicture(BaseModel):
    """The picture the app cut for one of a Drive comment's boxes, which the
    server keeps beside the comment, as a workspace keeps a box's picture in
    its folder."""

    model_config = ConfigDict(extra="forbid")
    #: The box's index in ``anchor.boxes``.
    box: int = Field(ge=0, le=63)
    #: The picture, sent as base64 and held as its bytes.
    data: Annotated[bytes, BeforeValidator(_picture_bytes)]


class CreateCommentRequest(BaseModel):
    anchor: CommentAnchor
    body: CommentText
    #: A new comment waits on the file or in a thread's queue; only a chat
    #: send carries it to the agent.
    delivery: Literal["note", "queued"] = "note"
    thread_id: ThreadId | None = None
    file_sha256: Annotated[str | None, AfterValidator(_sha256)] = None
    title: str | None = Field(default=None, max_length=2000)
    #: A Drive file's boxes' pictures, at most one per box.
    pictures: list[BoxPicture] | None = Field(default=None, max_length=64)

    @field_validator("title", mode="before")
    @classmethod
    def _storable_title(cls, value: Any) -> Any:
        return _whole_pairs(value)

    @field_validator("pictures", mode="before")
    @classmethod
    def _bounded_pictures(cls, value: Any) -> Any:
        """Refused before any of it is decoded: each picture passes its own
        bound, and 64 of them would be 64 MiB held to learn that 8 is the most.
        The exact sum is checked once they are bytes (``_check_pictures``)."""
        if isinstance(value, list):
            sent = sum(
                len(p["data"])
                for p in value
                if isinstance(p, dict) and isinstance(p.get("data"), str)
            )
            if sent > _PICTURES_MAX_CHARS:
                raise ValueError("the pictures are at most 8 MiB together")
        return value

    def check_against(self, kind: RecordKind) -> None:
        """Refuse an anchor of the other kind of record: a chart's marks find
        nothing in a file, and a file's anchor nothing on a chart. A box on a
        Drive file names no picture of its own: there is no workspace folder
        to keep it in, so its picture comes in ``pictures`` and the server
        names it. Refused as the body's own validation refuses, so a client
        reads one shape of 422."""
        if (self.anchor.kind == "chart") != (kind == "chart"):
            reason = (
                "a chart takes a chart anchor"
                if kind == "chart"
                else "a file takes no chart anchor"
            )
            _refuse(("body", "anchor", "kind"), reason, self.anchor.kind)
        for at, box in enumerate(self.anchor.boxes or ()):
            if box.picture is None:
                continue
            if kind == "drive":
                _refuse(
                    ("body", "anchor", "boxes", at, "picture"),
                    "a box on a Drive file has no picture",
                    box.picture,
                )
            if not re.fullmatch(PICTURE_PATH, box.picture):
                _refuse(
                    ("body", "anchor", "boxes", at, "picture"),
                    "a box's picture is in the workspace's comments folder",
                    box.picture,
                )
        self._check_pictures(kind)

    def _check_pictures(self, kind: RecordKind) -> None:
        if not self.pictures:
            return
        if kind != "drive":
            _refuse(("body", "pictures"), "only a Drive file's comment has pictures", None)
        boxes = self.anchor.boxes
        if boxes is None:
            _refuse(("body", "pictures"), "pictures go with a region's boxes", None)
        named: set[int] = set()
        total = 0
        for at, picture in enumerate(self.pictures):
            loc = ("body", "pictures", at, "box")
            if picture.box >= len(boxes):
                _refuse(loc, "a picture names one of the anchor's boxes", picture.box)
            if picture.box in named:
                _refuse(loc, "a box has one picture", picture.box)
            if boxes[picture.box].w == 0:
                _refuse(loc, "a point has no picture", picture.box)
            named.add(picture.box)
            total += len(picture.data)
        if total > _PICTURES_MAX_BYTES:
            _refuse(("body", "pictures"), "the pictures are at most 8 MiB together", None)

    def stored(self) -> tuple[dict[str, Any], tuple[CommentPicture, ...]]:
        """The anchor as it is kept, each box with a picture naming it, and
        the pictures under those names (``box-<n>``, n from 1)."""
        anchor = self.anchor.model_dump(exclude_none=True)
        kept: list[CommentPicture] = []
        for sent in self.pictures or ():
            picture = CommentPicture.of_box(sent.box, sent.data)
            anchor["boxes"][sent.box]["picture"] = picture.name
            kept.append(picture)
        return anchor, tuple(kept)

    def file_fields(self, kind: RecordKind) -> tuple[str | None, str | None]:
        """The ``file_sha256`` and ``title`` a comment keeps: none on a chart,
        which has no file to hash or title to read."""
        if kind == "chart":
            return None, None
        return self.file_sha256, self.title


def _refuse(loc: tuple[Any, ...], reason: str, value: Any) -> None:
    raise RequestValidationError(
        [
            {
                "type": "value_error",
                "loc": loc,
                "msg": f"Value error, {reason}",
                "input": value,
            }
        ]
    )


class AddCommentMessageRequest(BaseModel):
    body: CommentText
    delivery: Literal["note", "queued"] | None = None
    thread_id: ThreadId | None = None


class EditCommentMessageRequest(BaseModel):
    body: CommentText


class UpdateCommentRequest(BaseModel):
    delivery: Literal["note", "queued"] | None = None
    thread_id: ThreadId | None = None
    status: Literal["open", "resolved"] | None = None


class MarkCommentReadRequest(BaseModel):
    #: The ``seq`` of the newest message the view displayed, so a reply that
    #: landed after it stays unread.
    through: int = Field(ge=0, le=2**31 - 1)
