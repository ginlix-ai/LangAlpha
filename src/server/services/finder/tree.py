"""The Mac's directory projection, over the same routes as the file tools."""

from hashlib import sha256
from typing import Any
from unicodedata import normalize

from harness.core.paths import WorkspaceLayout
from src.server.database import shared_workspaces, workspace as workspace_db
from src.server.database.thread_transcripts import visible_to_member
from src.server.services.livefs.history import TranscriptRoute
from src.server.services.livefs.routes import not_found
from src.server.services.livefs.tokens import LivefsIdentity
from src.server.services.livefs.tree import LivefsTree, Directory, Routed, mounted_path
from src.server.services.shared_workspaces.access import (
    NoAccess,
    caller_seat,
    workspace_access,
)

_USER = {"memory", "automations", "profile"}
_ROOT = {"user", "workflows", "computer", "workspaces"}


class FinderTree(LivefsTree):
    """Only explicitly supported routes may be cached on the Mac."""

    inline_trees = False

    @staticmethod
    def listing_entries(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # Automation state changes the rendered bytes but deliberately
        # leaves the edit precondition alone. Finder needs both versions.
        for entry in entries:
            if "content" in entry:
                content = entry.pop("content")
                entry["content_hash"] = sha256(content.encode()).hexdigest()
        return entries

    async def _resolve(self, parts: tuple[str, ...]) -> Directory | Routed:
        if parts and parts[0] not in _ROOT:
            raise not_found(mounted_path("/".join(parts)))
        if len(parts) > 1 and parts[0] == "user" and parts[1] not in _USER:
            raise not_found(mounted_path("/".join(parts)))
        if parts == ("workspaces",):
            folders = await workspace_folders(self._identity)
            return Directory(mounted_path("workspaces"), tuple(f["id"] for f in folders))
        node = await super()._resolve(parts)
        if isinstance(node, Directory) and parts in ((), ("user",)):
            allowed = _USER if parts else _ROOT
            return Directory(node.path, tuple(n for n in node.names if n in allowed))
        return node

    async def _workspace_node(
        self, workspace: dict[str, Any] | None, mounted: str, rest: tuple[str, ...]
    ) -> Directory | Routed:
        if not workspace or not shared_workspaces.is_holder(workspace.get("user_id")):
            return await super()._workspace_node(workspace, mounted, rest)
        # Shared workspaces expose transcripts only. Recheck membership on
        # direct reads too, regardless of what Finder enumerated earlier.
        user = self._identity.user_id
        try:
            access = await workspace_access(workspace, user)
        except NoAccess:
            raise not_found(mounted) from None
        if not access.is_shared or (len(rest) > 1 and rest[1] != "transcripts"):
            raise not_found(mounted)
        if len(rest) == 1:
            return Directory(mounted, ("transcripts",))
        layout = self._layout.for_workspace(None)
        route = TranscriptRoute(
            str(workspace["workspace_id"]), layout, scope=visible_to_member(user)
        )
        return Routed(route, layout.join(WorkspaceLayout.TRANSCRIPTS_DIR, *rest[2:]))


async def workspace_folders(identity: LivefsIdentity) -> list[dict[str, str]]:
    rows = await workspace_db.get_live_workspace_folders_for_computer(
        identity.computer_id
    )
    entries = []
    seen: set[str] = set()

    def add(workspace_id: str, label: str, suffix: str = "") -> None:
        stem = (
            (label.replace("/", "∕").strip() or "Workspace")
            .encode()[:200]
            .decode(errors="ignore")
        )
        name = stem + suffix
        attempt = 0
        while name in (".", "..") or normalize("NFC", name.casefold()) in seen:
            attempt += 1
            number = "" if attempt == 1 else f" {attempt}"
            tail = f"{suffix} ({workspace_id}){number}"
            prefix = stem.encode()[: 255 - len(tail.encode())].decode(errors="ignore")
            name = prefix + tail
        seen.add(normalize("NFC", name.casefold()))
        entries.append({"id": workspace_id, "name": name})

    for row in rows:
        name = row["dir_name"] or "Home"
        if str(row["user_id"]) == identity.user_id and "/" not in name:
            add(str(row["workspace_id"]), name)
    if seat := await caller_seat(identity.user_id):
        for workspace_id, label in await shared_workspaces.transcript_folders(
            identity.user_id, seat.org_id, seat.team_ids
        ):
            add(workspace_id, label, " (shared)")
    return entries
