"""Shared workspaces as clients and the console see them."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field, StrictBool, field_validator, model_validator

from src.server.database.shared_workspaces import BotMakers, Role, ShareOut
from src.server.models.workspace import WorkspaceResponse

MAX_MEMBERS_AT_CREATE = 50
#: Longer than any id the auth service makes; a bound, not a format.
TEAM_ID_MAX = 100
#: The workspace's bot settings, which an organization admin who reaches it
#: may set without managing it (``SharingUpdate.only_bot_settings``).
BOT_SETTINGS = frozenset({"bot_makers", "bot_outside_calls"})

Standing = Literal["active", "deleted", "gone"]


class TeamRef(BaseModel):
    """The team a shared workspace names."""

    id: str
    #: Its name, when the caller is in it; the roster read gives it to
    #: anyone else who reaches the workspace.
    name: Optional[str] = None


class CardAvatar(BaseModel):
    user_id: str
    name: str | None
    email: str | None
    avatar_url: str | None


class SharedBlock(BaseModel):
    # The list includes a preview. Other responses leave the count unset.
    member_count: int | None = None
    avatars: list[CardAvatar] = Field(default_factory=list)
    #: The caller's role: ``manager`` or ``member``.
    role: str
    can_manage: bool
    #: Everyone in the organization may use it, beside the listed people.
    everyone: bool
    created_by: Optional[str] = None
    #: Who may share its work outside it: ``managers``, ``members`` or
    #: ``none``. Kept, and not applied, while it is open to everyone.
    sharing: ShareOut = "managers"
    #: The caller may share its work with the organization and publish it
    #: to the knowledge base.
    can_share_out: bool = True
    #: The caller may turn a thread's or file's link on or off.
    can_change_links: bool = True
    #: The caller is on its own list of people; false for someone who
    #: reaches it only through its team or everyone, who cannot leave it.
    listed: bool = True
    #: The team it names, beside its listed people; None for none.
    team: Optional[TeamRef] = None
    teams: list[TeamRef] = Field(default_factory=list)
    #: The caller is an admin of that team, so manages it without being
    #: listed as a manager.
    team_admin: bool = False
    #: Members may bring their bots here; while false no bot is in its chats.
    member_bots: bool = True
    #: Who may make the workspace's own bots: ``members`` (anyone it reaches)
    #: or ``managers``.
    bot_makers: BotMakers = "members"
    #: Its bots answer calls from other workspaces' group chats; off by
    #: default. Whoever sets ``bot_makers`` sets it.
    bot_outside_calls: bool = False


class SharedWorkspace(BaseModel):
    workspace: WorkspaceResponse
    shared: SharedBlock
    #: In the caller's list: a thread there whose latest turn ended after
    #: the caller last read it. False on the answer to a create.
    has_unread: bool = False


class SharedWorkspaceList(BaseModel):
    workspaces: list[SharedWorkspace]
    #: Whether the caller may create one (the ``shared_workspaces.create`` rule).
    can_create: bool


class DriveConfirmation(BaseModel):
    # Echo the warning for this change after the manager confirms.
    drive_confirmation: str | None = Field(None, max_length=64)


class DriveGrant(BaseModel):
    space_id: UUID
    writable: StrictBool


class DriveChange(DriveConfirmation):
    # Null removes the space.
    writable: StrictBool | None


class DriveGrantView(DriveGrant):
    name: str
    team_id: str | None
    outside_team: bool | None
    grantor_has_access: bool | None


class TeamSelection(DriveConfirmation):
    # Keep accepting a single team from existing clients.
    team_id: Optional[str] = Field(None, min_length=1, max_length=TEAM_ID_MAX)
    team_ids: list[Annotated[str, Field(min_length=1, max_length=TEAM_ID_MAX)]] = Field(
        default_factory=list, max_length=32
    )

    @property
    def selected_teams(self) -> tuple[str, ...]:
        return (self.team_id,) if self.team_id else tuple(self.team_ids)

    @model_validator(mode="after")
    def _selection(self) -> "TeamSelection":
        if {"team_id", "team_ids"} <= self.model_fields_set:
            raise ValueError("send team_ids or team_id, not both")
        if len(set(self.team_ids)) != len(self.team_ids):
            raise ValueError("send each team once")
        return self


class SharedWorkspaceCreate(TeamSelection):
    drive: list[DriveGrant] = Field(default_factory=list)
    name: str = Field(..., min_length=1, max_length=100)
    description: Optional[str] = Field(None, max_length=1000)
    everyone: bool = False
    #: Email addresses of active members of the caller's organization.
    members: list[str] = Field(default_factory=list, max_length=MAX_MEMBERS_AT_CREATE)

    @model_validator(mode="after")
    def _team_or_everyone(self) -> "SharedWorkspaceCreate":
        if len({g.space_id for g in self.drive}) != len(self.drive):
            raise ValueError("send each Drive space once")
        if self.everyone and self.selected_teams:
            raise ValueError("a workspace open to everyone names no team")
        return self


class SharedStanding(BaseModel):
    #: ``active`` while the caller reaches it; ``deleted`` when it was deleted
    #: while they did; ``gone`` otherwise, which says nothing more.
    state: Standing


class Member(BaseModel):
    user_id: str
    name: Optional[str] = None
    email: Optional[str] = None
    avatar_url: Optional[str] = None
    role: Role
    #: False when the person's access through the organization has ended
    #: (suspended or removed); None while their account cannot be read.
    active: Optional[bool] = None
    added_at: datetime


class You(BaseModel):
    role: str
    team_admin: bool = False
    can_manage: bool
    can_share_out: bool
    can_change_links: bool
    listed: bool = True
    #: They may set ``bot_makers`` and ``bot_outside_calls``, which an
    #: organization admin may without managing it.
    can_set_bots: bool = False


class MemberContextView(BaseModel):
    """Whether a member's own answer preferences and personal memory reach
    the agent on their messages here: only while both are true."""

    #: The caller's organization grants it, and this deployment lets it
    #: (the ``shared_workspaces_member_context`` feature).
    organization: bool
    #: The workspace's managers have not turned it off here.
    workspace: bool
    #: This deployment offers it, so a manager may keep it out whatever
    #: their own organization's grant: a member may hold one of their own.
    offered: bool


class MembersView(BaseModel):
    name: str
    description: str | None = None
    access_revision: int = 0
    drive: list[DriveGrantView] = Field(default_factory=list)
    workspace_id: str
    everyone: bool
    #: Who may share its work outside it (``SharedBlock.sharing``).
    sharing: ShareOut
    members: list[Member]
    you: You
    #: The team it names (``SharedBlock.team``); its people come from
    #: ``GET .../team``.
    team: Optional[TeamRef] = None
    teams: list[TeamRef] = Field(default_factory=list)
    member_context: MemberContextView
    #: Members may bring their bots here (``SharedBlock.member_bots``).
    member_bots: bool = True
    #: Who may make its bots (``SharedBlock.bot_makers``).
    bot_makers: BotMakers = "members"
    #: Its bots answer other workspaces' calls (``SharedBlock.bot_outside_calls``).
    bot_outside_calls: bool = False


class TeamPerson(BaseModel):
    user_id: str
    name: Optional[str] = None
    email: Optional[str] = None
    avatar_url: Optional[str] = None
    #: Their role in the team: its admins manage the workspace.
    role: Literal["admin", "member"]
    #: An active member of the organization now.
    active: bool
    #: Also on the workspace's own list, so leaving the team keeps them in.
    listed: bool


class TeamView(BaseModel):
    """The team a shared workspace names, as the auth service says now."""

    id: str
    name: str
    people: list[TeamPerson]


class MemberAdd(DriveConfirmation):
    email: str = Field(..., min_length=3, max_length=320)
    role: Role = "member"


class MemberUpdate(BaseModel):
    role: Role


class ManagerTransfer(BaseModel):
    successor_id: str = Field(min_length=1)
    access_revision: int = Field(ge=0)


class WorkspaceEdits(DriveConfirmation):
    """The reviewed workspace settings, audience and Drive changes."""

    name: str | None = Field(None, min_length=1, max_length=80)
    description: str | None = Field(None, max_length=1000)
    access_revision: int = Field(ge=0)
    everyone: StrictBool
    team_ids: list[Annotated[str, Field(min_length=1, max_length=TEAM_ID_MAX)]] = Field(max_length=32)
    sharing: ShareOut | None = None
    member_context: StrictBool | None = None
    #: False takes every member's bot out of its chats until it is true again.
    member_bots: StrictBool | None = None
    bot_makers: BotMakers | None = None
    bot_outside_calls: StrictBool | None = None
    add: list[Annotated[str, Field(min_length=3, max_length=320)]] = Field(
        default_factory=list, max_length=MAX_MEMBERS_AT_CREATE
    )
    # Null removes a listed person or disconnects a Drive.
    roles: dict[str, Role | None] = Field(default_factory=dict)
    drive: dict[UUID, StrictBool | None] = Field(default_factory=dict)

    @field_validator("drive", mode="wrap")
    @classmethod
    def _distinct_drives(cls, value, validate):
        parsed = validate(value)
        if len(parsed) != len(value):
            raise ValueError("send each Drive once")
        return parsed

    @model_validator(mode="after")
    def _audience(self) -> "WorkspaceEdits":
        if self.everyone and self.team_ids:
            raise ValueError("a workspace open to everyone names no team")
        if len(set(self.team_ids)) != len(self.team_ids):
            raise ValueError("send each team once")
        return self


class SharingUpdate(TeamSelection):
    everyone: Optional[bool] = None
    #: Who may share the workspace's work outside it.
    sharing: Optional[ShareOut] = None
    access_revision: int | None = Field(None, ge=0)
    #: False keeps members' own context out of this workspace; true follows
    #: the organization's grant.
    member_context: Optional[StrictBool] = None
    #: False takes every member's bot out of its chats; true lets them back.
    member_bots: Optional[StrictBool] = None
    #: Who may make the workspace's own bots, which a manager or an
    #: organization admin sets.
    bot_makers: Optional[BotMakers] = None
    #: Whether its bots answer calls from other workspaces' group chats, set
    #: by whoever sets ``bot_makers``.
    bot_outside_calls: Optional[StrictBool] = None

    @property
    def changes_team(self) -> bool:
        return bool({"team_id", "team_ids"} & self.model_fields_set)

    @property
    def changes_settings(self) -> bool:
        return (
            self.sharing is not None
            or self.member_context is not None
            or self.member_bots is not None
            or self.bot_makers is not None
            or self.bot_outside_calls is not None
        )

    @property
    def only_bot_settings(self) -> bool:
        """Sets the workspace's bot settings (who makes them, whether they
        answer other workspaces' calls) and nothing else, which an
        organization admin may do without managing the workspace."""
        return (
            self.bot_makers is not None or self.bot_outside_calls is not None
        ) and self.model_fields_set <= BOT_SETTINGS

    @model_validator(mode="after")
    def _something(self) -> "SharingUpdate":
        if self.everyone is None and not (self.changes_settings or self.changes_team):
            raise ValueError(
                "send everyone, sharing, team_id, member_context, member_bots, bot_makers"
                " or bot_outside_calls"
            )
        if self.everyone and self.selected_teams:
            raise ValueError("a workspace open to everyone names no team")
        return self


class ConsoleMember(BaseModel):
    user_id: str
    name: Optional[str] = None
    email: Optional[str] = None
    role: Role
    added_at: datetime


class ConsoleBot(BaseModel):
    bot_id: str
    name: str
    handle: str


class ConsoleSettings(BaseModel):
    """A shared workspace's settings an organization admin changes in the
    console; each omitted stays as it is."""

    bot_makers: Optional[BotMakers] = None
    bot_outside_calls: Optional[StrictBool] = None

    @model_validator(mode="after")
    def _something(self) -> "ConsoleSettings":
        if self.bot_makers is None and self.bot_outside_calls is None:
            raise ValueError("send bot_makers or bot_outside_calls")
        return self


class ConsoleSharedWorkspace(BaseModel):
    workspace_id: str
    name: str
    description: Optional[str] = None
    created_by: str
    created_by_name: Optional[str] = None
    created_at: datetime
    #: Open to everyone in the organization, beside the listed people.
    everyone: bool
    #: The team it names, beside the listed people, as the auth service ids
    #: it; None for none.
    team_id: Optional[str] = None
    team_ids: list[str] = Field(default_factory=list)
    #: Who its managers let share its work outside it: ``managers``,
    #: ``members`` or ``none``; applied only while ``everyone`` is false.
    sharing: ShareOut
    members: list[ConsoleMember]
    #: The user ids of its managers, in the order they were added.
    managers: list[str]
    #: The latest of the workspace's, its threads' and its computer's activity.
    last_activity_at: Optional[datetime] = None
    #: Its computer's state (``running``, ``stopped``, ...); None with no computer.
    computer_status: Optional[str] = None
    #: A run is under way in one of its threads now, a subagent's included.
    #: A turn paused on a question or approval runs nothing, so it is false.
    turn_running: bool = False
    #: Who may make its bots: ``members`` or ``managers``.
    bot_makers: BotMakers = "members"
    #: Its bots answer calls from other workspaces' group chats.
    bot_outside_calls: bool = False
    #: Its bots, which deleting it deletes with it.
    bots: list[ConsoleBot] = Field(default_factory=list)


class TeamUsage(BaseModel):
    #: The organization's live shared workspaces that name the team.
    workspaces: int


class ConsoleSharedWorkspacePage(BaseModel):
    workspaces: list[ConsoleSharedWorkspace]
    next_cursor: Optional[str]
