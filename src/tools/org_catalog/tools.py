"""Publishing and deploying the organization's skills, for the people who may.

The server runs these for the turn's own user, so nothing on the computer
holds a credential that can change the catalog; ``la catalog`` there only
reads it. Each call stops for the user's OK on the thread's approval card,
then checks the user's rights on the item as the app's own routes do.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import HTTPException
from langchain_core.tools import InjectedToolCallId

from harness.agent.parts import LAST, ToolSet
from harness.agent.tools.turn_tool import turn_tool
from src.server.database import org_catalog as db
from src.server.services.org_catalog import (
    audience,
    maintainers,
    publish,
    requests,
    rights,
    versions,
)
from src.server.models.org_catalog import NOTE_MAX
from src.server.services.org_catalog import agent as catalog
from src.server.services.org_catalog.agent import Answer, CatalogReach, FolderError
from src.server.services.org_catalog.diff import ChangedPaths
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.org_catalog.rights import Viewer


_LONG_NOTE = f"Refused: a note is at most {NOTE_MAX} characters; shorten it."


@dataclass(frozen=True)
class Change:
    """A write as the user is asked about it: ``shown`` on the card,
    ``declined`` what they would decline (``publishing dcf``), ``apply`` the
    write once they approve, answering what the model reads, ``item_id`` the
    item it changes (None for a skill not in the catalog yet), and ``pin``
    what the card stands for beyond its text."""

    shown: Mapping[str, Any]
    declined: str
    apply: Callable[[], Awaitable[str]]
    item_id: str | None
    pin: str = ""


#: A write's first step: the change to ask about, or the answer when there is
#: nothing to ask (a refusal, or nothing to do).
Prepare = Callable[[Viewer], Awaitable["Change | str"]]

#: The answer when what the card stood for moved before the write: on the
#: resumed run's read, or under the write's own lock after it.
_CHANGED = (
    "Refused: what the user was shown changed before they answered, so nothing "
    "changed. Call again to ask them about it as it is now."
)
#: The services' refusals of a write whose item moved under its lock.
_CHANGED_KINDS = frozenset({"changed", "audience_changed"})


def _joined(paths: list[str]) -> str:
    return ", ".join(paths) if paths else "none"


def _files(changes: ChangedPaths) -> dict[str, str]:
    return {
        "adds": _joined(changes.added),
        "changes": _joined(changes.changed),
        "removes": _joined(changes.removed),
    }


def _declined(answer: Answer, what: str) -> str:
    said = f', saying: "{answer.feedback}"' if answer.feedback else ""
    return f"The user declined {what}{said}. Nothing changed."


async def _then(write: Awaitable[Any], said: str) -> str:
    await write
    return said


def _team_ids(
    viewer: Viewer, names: list[str], kept: Mapping[str, str] | None = None
) -> list[str]:
    """Team ids for the names the user gave, among their account's teams and
    ``kept`` (an item's audience, by id), which they may name to leave it."""
    by_name: dict[str, set[str]] = {}
    for teams in (viewer.team_names, kept or {}):
        for tid, name in teams.items():
            by_name.setdefault(name.casefold(), set()).add(tid)
    ids, unknown, ambiguous = [], [], []
    for name in names:
        found = by_name.get(name.strip().casefold(), set())
        if len(found) == 1:
            ids.extend(found)
        else:
            (ambiguous if found else unknown).append(name)
    if ambiguous:
        raise CatalogRefusal(
            400, "ambiguous_team", f"More than one team is named {', '.join(ambiguous)}."
        )
    if unknown:
        known = sorted({*viewer.team_names.values(), *(kept or {}).values()})
        where = "yours or the skill's" if kept else "yours"
        raise CatalogRefusal(
            400, "unknown_team",
            f"No team named {', '.join(unknown)} among {where}: {', '.join(known) or 'none'}.",
        )
    return ids


async def _write(
    name: str, call_id: str, *, user_id: str, thread_id: str, prepare: Prepare
) -> str:
    """One write: the user's rights read fresh, the change prepared and
    asked about, then made once they approve what still holds. A resumed
    turn runs the tool again from its start, so this all runs again with the
    answer; each service write checks the rights again in its transaction."""
    try:
        viewer = await rights.viewer_for(user_id, recheck=True)
        change = await prepare(viewer)
        if isinstance(change, str):
            return change
        # The card names a skill: a yes holds only for the item that name
        # read as then, in the organization the user was in then.
        pin = f"{viewer.org_id}:{change.item_id}|{change.pin}"
        answer = await catalog.confirm(
            name, thread_id=thread_id, tool_call_id=call_id, shown=change.shown, pin=pin
        )
        if answer.outcome == "declined":
            return _declined(answer, change.declined)
        if answer.outcome == "unrecorded":
            return (
                "Refused: the user's answer could not be checked against what they were "
                "shown, so nothing changed. Call again to ask them."
            )
        if answer.outcome == "changed":
            return _CHANGED
        try:
            return await change.apply()
        except CatalogRefusal as exc:
            if exc.kind in _CHANGED_KINDS:
                return _CHANGED
            raise
    except FolderError as exc:
        return str(exc) if exc.transient else f"Refused: {exc}"
    except CatalogRefusal as exc:
        return catalog.refusal_text(exc)
    except HTTPException as exc:
        return catalog.account_refusal_text(exc)


def build_catalog_tools(
    reach: CatalogReach, *, user_id: str, thread_id: str, sandbox: Any
) -> ToolSet:
    """The catalog tools the user's rights reach this turn: the author tools
    for one who maintains a skill, may start one or admins the organization,
    the deploy tools for an organization or team admin."""

    def write(name: str, call_id: str, prepare: Prepare) -> Awaitable[str]:
        return _write(name, call_id, user_id=user_id, thread_id=thread_id, prepare=prepare)

    @turn_tool("catalog_publish")
    async def catalog_publish(
        folder: str,
        note: str,
        tool_call_id: Annotated[str, InjectedToolCallId],
        draft: bool = False,
    ) -> str:
        """Publish a skill folder to the organization catalog as the next version of the skill of its name, or as a new skill. Asks the user to approve, showing the files it adds, changes and removes against the live version.

        Args:
            folder: The folder holding SKILL.md at its top, as you pass a path to Read. Hidden files, node_modules and __pycache__ are left out; files arrive without the executable bit.
            note: One line on what this version changes, shown with it in the catalog.
            draft: True to keep it from going live: a draft reaches only the user, until catalog_make_live.

        Returns:
            The version number, and whether it is live or a draft.
        """
        note = note.strip()
        if not note:
            return "Refused: a note is required."
        if len(note) > NOTE_MAX:
            return _LONG_NOTE

        async def prepare(viewer: Viewer) -> Change:
            content = await catalog.pull_folder(sandbox, folder)
            item = await publish.precheck(viewer, content, None)
            changes = await catalog.publish_changes(content.archive, item)
            # A version published after this read refuses the write: the card
            # stands for the item as it is now.
            last = item["last_version"] if item is not None else 0
            live = item["live_version"] if item is not None else None
            replaced = item["draft_version"] if item is not None else None

            async def apply() -> str:
                done = await publish.publish(
                    viewer, content, note=note, draft=draft, expected_last_version=last,
                    expected={"live_version": live, "draft_version": replaced},
                )
                state = "a draft" if draft else "live"
                made = ""
                if done.created and draft:
                    made = " as a new skill that only the user gets"
                elif done.created:
                    made = " as a new skill, which reaches no one until an admin deploys it"
                return f"Published {content.name} v{done.version}, {state}{made}."

            return Change(
                shown={
                    "skill": content.name,
                    "new skill": "yes" if item is None else "no",
                    "goes live": "no, a draft" if draft else "yes",
                    "note": note,
                    **_files(changes),
                    **({"replaces draft": f"v{replaced}"} if replaced is not None else {}),
                },
                declined=f"publishing {content.name}",
                apply=apply,
                item_id=item["item_id"] if item is not None else None,
                # The folder as it was read and the versions the file list
                # was drawn against.
                pin=f"{content.content_hash}:{last}:{live}:{replaced}",
            )

        return await write("catalog_publish", tool_call_id, prepare)

    @turn_tool("catalog_make_live")
    async def catalog_make_live(
        skill: str,
        version: int,
        tool_call_id: Annotated[str, InjectedToolCallId],
    ) -> str:
        """Make a version of a catalog skill live: promote its draft, or roll back to an earlier version. Asks the user to approve, showing the files that change against what is live.

        Args:
            skill: The skill's name in the catalog.
            version: The version to make live, from `la catalog show <skill>`.
        """

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            rights.require_maintain(viewer, item)
            live, draft = item["live_version"], item["draft_version"]
            if live == version:
                return f"{item['name']} v{version} is already live."
            changes = await catalog.version_changes(item, version)
            return Change(
                shown={
                    "skill": item["name"],
                    "make live": f"v{version}, "
                    + ("the current draft" if version == draft else "a past version"),
                    "live now": f"v{live}" if live is not None else "nothing",
                    "rollback": "yes" if live is not None and version < live else "no",
                    **_files(changes),
                },
                declined=f"making {item['name']} v{version} live",
                apply=lambda: _then(
                    versions.make_live(
                        viewer, item["item_id"], version,
                        expected={"live_version": live, "draft_version": draft},
                    ),
                    f"{item['name']} v{version} is live.",
                ),
                item_id=item["item_id"],
                # The draft the card was drawn against, which a promotion
                # clears and a rollback keeps.
                pin=str(draft),
            )

        return await write("catalog_make_live", tool_call_id, prepare)

    @turn_tool("catalog_unpublish")
    async def catalog_unpublish(
        skill: str, tool_call_id: Annotated[str, InjectedToolCallId]
    ) -> str:
        """Take a catalog skill's live version down, so it reaches no one; whoever published its draft still gets the draft. Its versions, draft and audience stay, and catalog_make_live brings one back. Asks the user to approve.

        Args:
            skill: The skill's name in the catalog.
        """

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            rights.require_maintain(viewer, item)
            if item["live_version"] is None:
                return f"{item['name']} has nothing live."
            return Change(
                shown={"skill": item["name"], "takes down": f"v{item['live_version']}"},
                declined=f"unpublishing {item['name']}",
                apply=lambda: _then(
                    versions.unpublish(
                        viewer, item["item_id"], expected={"live_version": item["live_version"]}
                    ),
                    f"{item['name']} is unpublished.",
                ),
                item_id=item["item_id"],
            )

        return await write("catalog_unpublish", tool_call_id, prepare)

    @turn_tool("catalog_discard_draft")
    async def catalog_discard_draft(
        skill: str, tool_call_id: Annotated[str, InjectedToolCallId]
    ) -> str:
        """Discard a catalog skill's draft: whoever published it then gets what the skill's audience gets, the live version or nothing. The draft stays in the skill's history. Asks the user to approve.

        Args:
            skill: The skill's name in the catalog.
        """

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            rights.require_maintain(viewer, item)
            if item["draft_version"] is None:
                return f"{item['name']} has no draft."
            return Change(
                shown={"skill": item["name"], "discards": f"v{item['draft_version']}"},
                declined=f"discarding {item['name']}'s draft",
                apply=lambda: _then(
                    versions.discard_draft(
                        viewer, item["item_id"], expected={"draft_version": item["draft_version"]}
                    ),
                    f"{item['name']}'s draft is discarded.",
                ),
                item_id=item["item_id"],
            )

        return await write("catalog_discard_draft", tool_call_id, prepare)

    @turn_tool("catalog_maintainers")
    async def catalog_maintainers(
        skill: str,
        tool_call_id: Annotated[str, InjectedToolCallId],
        add: list[str] | None = None,
        remove: list[str] | None = None,
    ) -> str:
        """Add or remove maintainers of a catalog skill, the people who may publish it, roll it back and unpublish it. Asks the user to approve.

        Args:
            skill: The skill's name in the catalog.
            add: Email addresses of members of the organization to add.
            remove: Email addresses of current maintainers to remove. A skill keeps at least one.
        """
        adding = [a.strip() for a in add or [] if a.strip()]
        removing = [r.strip().casefold() for r in remove or [] if r.strip()]
        if not adding and not removing:
            return "Refused: name someone to add or remove."

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            rights.require_maintain(viewer, item)
            current = await db.list_maintainers(item["item_id"])
            by_email = {(m.get("email") or "").casefold(): m["user_id"] for m in current}
            if missing := [r for r in removing if r not in by_email]:
                return f"Refused: not maintainers of {item['name']}: {', '.join(missing)}."
            added = await maintainers.members(viewer, adding)
            gone = [by_email[r] for r in removing]

            return Change(
                shown={"skill": item["name"], "adds": _joined(adding), "removes": _joined(removing)},
                declined=f"changing {item['name']}'s maintainers",
                # The people the card named, never the addresses resolved again.
                apply=lambda: _then(
                    maintainers.change(
                        viewer, item["item_id"], add_ids=[p["user_id"] for p in added], remove=gone
                    ),
                    f"{item['name']}'s maintainers are changed.",
                ),
                item_id=item["item_id"],
                # The people the addresses named.
                pin=",".join(p["user_id"] for p in added) + "|" + ",".join(gone),
            )

        return await write("catalog_maintainers", tool_call_id, prepare)

    @turn_tool("catalog_ask_audience")
    async def catalog_ask_audience(
        skill: str,
        note: str,
        tool_call_id: Annotated[str, InjectedToolCallId],
        teams: list[str] | None = None,
        organization: bool = False,
    ) -> str:
        """Ask the admins to deploy a catalog skill to more people: they see the request in the app and decide. Asks the user to approve sending it.

        Args:
            skill: The skill's name in the catalog.
            note: Why these people need it, for the admins.
            teams: Names of teams you belong to that should get it.
            organization: True to ask for the whole organization.
        """

        asked = note.strip()
        if len(asked) > NOTE_MAX:
            return _LONG_NOTE

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            rights.require_maintain(viewer, item)
            team_ids = _team_ids(viewer, teams or [])
            if not organization and not team_ids:
                return "Refused: ask for the organization or at least one team."
            return Change(
                shown={
                    "skill": item["name"],
                    "for": "the whole organization" if organization else _joined(teams or []),
                    "note": asked,
                },
                declined="sending the request",
                apply=lambda: _then(
                    requests.ask(viewer, item["item_id"], organization, team_ids, asked),
                    f"Asked the admins to deploy {item['name']}.",
                ),
                item_id=item["item_id"],
                # The teams the names resolved to, which the card shows by name.
                pin=f"{organization}:{','.join(sorted(team_ids))}",
            )

        return await write("catalog_ask_audience", tool_call_id, prepare)

    @turn_tool("catalog_set_audience")
    async def catalog_set_audience(
        skill: str,
        tool_call_id: Annotated[str, InjectedToolCallId],
        teams: list[str] | None = None,
        organization: bool = False,
    ) -> str:
        """Set who a catalog skill reaches: the whole organization, chosen teams, or no one. It reaches them from their next message. Asks the user to approve.

        A team admin changes only the teams they admin; the whole organization is an organization admin's.

        Args:
            skill: The skill's name in the catalog.
            teams: Names of the teams it should reach, from the user's teams and those it reaches now; the full list, replacing the current one.
            organization: True for the whole organization.
        """

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            kept = {t: item["audience_team_names"].get(t, t) for t in item["audience_team_ids"]}
            team_ids = _team_ids(viewer, teams or [], kept)
            before = (bool(item["audience_org"]), frozenset(item["audience_team_ids"]))
            rights.require_audience_change(viewer, before, (organization, frozenset(team_ids)))
            was = (
                "the whole organization"
                if item["audience_org"]
                else _joined(list(item["audience_team_names"].values()))
                if item["audience_team_ids"]
                else "no one"
            )
            now = (
                "the whole organization"
                if organization
                else _joined(teams or [])
                if team_ids
                else "no one"
            )
            done = (
                f"{item['name']} now reaches {now}."
                if item["live_version"] is not None or now == "no one"
                else f"{item['name']}'s audience is set to {now}; it reaches them once a "
                "version is live."
            )
            return Change(
                shown={"skill": item["name"], "reaches now": was, "will reach": now},
                declined=f"changing who gets {item['name']}",
                apply=lambda: _then(
                    audience.set_audience(
                        viewer, item["item_id"], organization, team_ids,
                        expected=audience.as_expected(*before),
                    ),
                    done,
                ),
                item_id=item["item_id"],
                # The audience before and after by its teams, whose names
                # the card shows.
                pin=(
                    f"{before[0]}:{','.join(sorted(before[1]))}"
                    f"|{organization}:{','.join(sorted(team_ids))}"
                ),
            )

        return await write("catalog_set_audience", tool_call_id, prepare)

    @turn_tool("catalog_dismiss_requests")
    async def catalog_dismiss_requests(
        skill: str, tool_call_id: Annotated[str, InjectedToolCallId]
    ) -> str:
        """Dismiss the open requests to deploy a catalog skill that you may answer, without changing who gets it. Asks the user to approve.

        Args:
            skill: The skill's name in the catalog.
        """

        async def prepare(viewer: Viewer) -> Change | str:
            item = await catalog.item_named(viewer, skill)
            open_requests = [
                r
                for r in await db.list_open_requests(item["item_id"])
                if rights.may_dismiss(viewer, r)
            ]
            if not open_requests:
                return f"{item['name']} has no open request you can dismiss."

            async def apply() -> str:
                await requests.dismiss_open(
                    viewer, item["item_id"], [r["request_id"] for r in open_requests]
                )
                return f"Dismissed {len(open_requests)} request(s) for {item['name']}."

            return Change(
                shown={
                    "skill": item["name"],
                    "dismisses": "; ".join(
                        f"{r['requested_by_name']}: {r['note']}" for r in open_requests
                    ),
                },
                declined="dismissing the requests",
                apply=apply,
                item_id=item["item_id"],
                # The requests themselves: two can read alike on the card.
                pin=",".join(sorted(str(r["request_id"]) for r in open_requests)),
            )

        return await write("catalog_dismiss_requests", tool_call_id, prepare)

    tools = []
    if reach.author:
        tools += [
            catalog_publish,
            catalog_make_live,
            catalog_unpublish,
            catalog_discard_draft,
            catalog_maintainers,
            catalog_ask_audience,
        ]
    if reach.deploy:
        tools += [catalog_set_audience, catalog_dismiss_requests]
    return ToolSet(
        name="org_catalog",
        tools=tuple(tools),
        # Publishing reads a folder off the computer; the rest reach only
        # the server.
        free_of_computer=tuple(t.name for t in tools if t is not catalog_publish),
        main_only=True,
        place=LAST,
    )
