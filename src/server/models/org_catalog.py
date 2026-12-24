"""Request and response models for the organization catalog's routes."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, Field

NOTE_MAX = 500


def _note(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("a note is required")
    return value


#: A version's note, trimmed; blank is refused.
Note = Annotated[str, AfterValidator(_note)]


class Team(BaseModel):
    id: str
    name: str


class Audience(BaseModel):
    org: bool
    teams: list[Team]

    @classmethod
    def of(cls, org: bool, ids: Iterable[str], names: Mapping[str, str]) -> Audience:
        """The teams ``ids`` by the names known for them, blank for none."""
        return cls(org=org, teams=[Team(id=t, name=names.get(t, "")) for t in ids])


class ItemSummary(BaseModel):
    item_id: str
    kind: Literal["skill"] = "skill"
    name: str
    description: str
    live_version: int | None
    #: None unless the viewer may see drafts.
    draft_version: int | None
    last_version: int
    audience: Audience
    #: The agent gets this item: the live version where the audience
    #: includes the viewer, or in its place a draft they published.
    reaches_me: bool
    maintainer: bool
    #: May publish a version of it: maintains it or admins the organization.
    may_publish: bool
    #: Has a version and an empty audience, or an open request.
    waiting: bool
    #: The viewer has a skill of their own by this name, which this one
    #: takes the place of.
    shadows_own: bool
    live_note: str | None
    live_published_at: datetime | None
    updated_at: datetime


class Version(BaseModel):
    version: int
    note: str
    publisher_name: str | None
    published_at: datetime
    content_hash: str
    file_count: int
    archive_bytes: int
    live: bool
    draft: bool


class Maintainer(BaseModel):
    user_id: str
    name: str | None
    email: str | None


class Request(BaseModel):
    request_id: str
    org: bool
    teams: list[Team]
    note: str
    requested_by_name: str | None
    requested_at: datetime


class Rights(BaseModel):
    #: Publish a version, make one live, discard the draft, unpublish.
    publish: bool
    deploy_org: bool
    #: The teams the viewer may add to or remove from the audience.
    deploy_teams: list[Team]
    manage_maintainers: bool


class ItemDetail(ItemSummary):
    versions: list[Version]
    maintainers: list[Maintainer]
    requests: list[Request]
    rights: Rights


class ItemsPage(BaseModel):
    items: list[ItemSummary]
    #: May publish a skill the catalog does not hold yet.
    can_publish: bool
    #: Where the viewer may deploy.
    deployer: Audience
    #: The viewer's own teams, which a request for an audience may name.
    teams: list[Team] = Field(default_factory=list)


class Event(BaseModel):
    action: str
    actor_name: str | None
    version: int | None
    detail: dict[str, Any]
    at: datetime


class EventsPage(BaseModel):
    events: list[Event]


class FileEntry(BaseModel):
    path: str
    bytes: int
    #: The file, base64.
    content: str
    #: Whether it was published with its executable bit.
    executable: bool = False


class FilesOut(BaseModel):
    files: list[FileEntry]


class FileChange(BaseModel):
    path: str
    change: Literal["added", "removed", "changed"]
    #: A unified diff; None when ``omitted`` says why. Empty when the text
    #: is the same (only the executable bit changed) or both sides are empty.
    diff: str | None = None
    #: Why there is no diff: ``binary``, ``too_large`` (over the per-file
    #: bounds) or ``cap`` (the comparison's size cap was spent).
    omitted: Literal["binary", "too_large", "cap"] | None = None
    #: The executable bit turned on (an executable file added included) or
    #: off; None when it did not change.
    mode: Literal["+x", "-x"] | None = None


class DiffOut(BaseModel):
    from_version: int
    to_version: int
    files: list[FileChange]
    #: Some file was left without its diff for the size cap.
    truncated: bool = False


class PublishIn(BaseModel):
    skill_name: str = Field(min_length=1, max_length=64)
    #: The workspace whose own skill of that name is published; None for the
    #: account's.
    workspace_id: str | None = None
    note: Note = Field(min_length=1, max_length=NOTE_MAX)
    draft: bool = False
    #: Refuse with ``changed`` unless the item's last version is this one.
    expected_last_version: int | None = None


class PublishOut(BaseModel):
    item: ItemSummary
    version: int
    created: bool


class VersionsNow(BaseModel):
    """An item's live version and draft as a client last read them."""

    live_version: int | None
    draft_version: int | None


class LiveIn(BaseModel):
    version: int = Field(ge=1)
    #: The item as the page showed it when the user chose. When given, the
    #: change is refused 409 ``changed`` once the live version or the draft
    #: has moved since, rather than acting on what the user never saw.
    expected: VersionsNow | None = None


class AudienceNow(BaseModel):
    """An item's audience as a client last read it."""

    org: bool
    team_ids: list[str] = Field(default_factory=list, max_length=500)


class AudienceIn(BaseModel):
    org: bool
    team_ids: list[str] = Field(default_factory=list, max_length=500)
    #: The audience this change starts from, the teams in any order. When
    #: given, a save refused 409 ``audience_changed`` once someone else has
    #: changed it since, rather than overwriting their change.
    expected: AudienceNow | None = None


# --- what the user approves ------------------------------------------------------
# A computer's change to the catalog waits for the user's OK; the approval
# dialog shows one of these as the request's ``details``, by ``kind``.


class AudienceSide(BaseModel):
    org: bool
    #: By name, or by id for a team no name is known for.
    teams: list[str]


class PublishChange(BaseModel):
    kind: Literal["publish"] = "publish"
    #: The catalog holds no skill of this name yet.
    new: bool
    draft: bool
    note: str
    #: The draft this publish takes the place of.
    replaces_draft: int | None
    #: Who the version reaches once live; None for a draft or a new skill.
    audience: AudienceSide | None
    #: Each file against what is live; against nothing for a new skill.
    diff: list[FileChange]


class LiveChange(BaseModel):
    kind: Literal["live"] = "live"
    version: int
    live_now: int | None
    rollback: bool
    #: Who the version reaches.
    audience: AudienceSide
    #: Each file of ``version`` against what is live now.
    diff: list[FileChange]


class VersionChange(BaseModel):
    """Unpublishing the live version, or discarding the draft."""

    kind: Literal["unpublish", "discard"]
    version: int


class MaintainerChange(BaseModel):
    kind: Literal["maintainer_add", "maintainer_remove"]
    email: str | None
    person_name: str | None


class AskChange(BaseModel):
    kind: Literal["ask"] = "ask"
    org: bool
    #: The teams asked for, by name.
    teams: list[str]
    note: str


class AudienceChange(BaseModel):
    kind: Literal["audience"] = "audience"
    before: AudienceSide
    after: AudienceSide


class DismissChange(BaseModel):
    kind: Literal["dismiss"] = "dismiss"
    requested_by: str | None
    note: str


CatalogChange = Annotated[
    PublishChange | LiveChange | VersionChange | MaintainerChange | AskChange
    | AudienceChange | DismissChange,
    Field(discriminator="kind"),
]


class MaintainerIn(BaseModel):
    email: str = Field(min_length=3, max_length=320)


class RequestIn(BaseModel):
    org: bool = False
    team_ids: list[str] = Field(default_factory=list, max_length=500)
    note: str = Field(default="", max_length=NOTE_MAX)


# --- the platform console -------------------------------------------------------

#: What the console's listing may name: it still filters by the kinds the
#: library held before the knowledge base, and a retired one lists nothing.
ConsoleKind = Literal["thread", "file", "skill"]


class ServiceLibraryItem(BaseModel):
    """One live catalog item, in the shape the platform console parses."""

    item_id: str
    kind: Literal["skill"]
    title: str
    summary: str
    publisher_name: str | None
    mine: bool = False
    #: Who the live version reaches; None while it reaches no one.
    audience: Literal["organization", "teams"] | None
    published_at: datetime
    updated_at: datetime
    skill_name: str
    installed: bool = False
    update_available: bool = False
    publisher_id: str
    #: The console requires the field; every item it is sent is live.
    listed: bool = True


class ServiceLibraryPage(BaseModel):
    items: list[ServiceLibraryItem]
    next_cursor: str | None
