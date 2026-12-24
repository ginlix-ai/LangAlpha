"""Publishing a version: from one of the publisher's own skills, or from an
archive (``la admin catalog publish <folder>``).

The skill's name is the item's. A name the catalog does not hold yet makes
a new item, which waits for a deployer to give it an audience; the
publisher becomes its maintainer. A name it holds takes a new version from
its maintainers and org admins only. The archive is stored before the
transaction (a slow upload holds no lock) under a content-addressed key, so
a publish the transaction then refuses leaves at most an object no version
names.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, NamedTuple

from src.server.database import org_catalog as db
from src.server.database import workspace as workspace_db
from src.server.database.home_workspace import acting_for
from src.server.models.org_catalog import ItemSummary
from src.server.services import skill_archive_storage
from src.server.services.activity import Action
from src.server.services.org_catalog import rights, views
from src.server.services.org_catalog.edit import held, require_unchanged
from src.server.services.org_catalog.errors import CatalogRefusal, not_found, storage_failed
from src.server.services.org_catalog.rights import Viewer
from src.server.services.user_skills.limits import MAX_SKILL_INLINE_BLOB_BYTES
from src.server.services.user_skills.materialize import fetch_skill_archive
from src.server.services.user_skills.validate import (
    SkillValidationError,
    reserved_skill_names,
    validate_skill_archive,
)
from src.server.utils.api import require_workspace_owner
from src.server.utils.pg_sanitize import normalize_uuid


@dataclass(frozen=True)
class Content:
    """One version's content, whatever it came from."""

    name: str
    description: str
    content_hash: str
    archive: bytes
    file_count: int
    source_kind: str
    source_workspace_id: str | None = None


class Published(NamedTuple):
    #: The item as the publisher now sees it.
    item: ItemSummary
    version: int
    created: bool


async def from_skill(user_id: str, skill_name: str, workspace_id: str | None) -> Content:
    """The publisher's own skill: the account's, or a workspace's, named by
    its id in any form a UUID takes and kept in its canonical one."""
    scope = None
    if workspace_id is not None:
        workspace_id = normalize_uuid(workspace_id)
        workspace = await workspace_db.get_workspace(workspace_id) if workspace_id else None
        require_workspace_owner(workspace, user_id=user_id)
        scope = acting_for(user_id, workspace_id)
    # The row and its inline bytes in one read; an object's key is
    # content-addressed, so the key read with the hash names its bytes.
    row = await db.own_skill(user_id, skill_name, scope)
    if row is None:
        raise not_found()
    if row.get("plugin_id"):
        raise CatalogRefusal(
            409, "plugin_skill",
            "A skill a plugin installed can't be published. Publish one you uploaded.",
        )
    if row["archive_key"] is None and row["archive_blob"] is not None:
        archive = bytes(row["archive_blob"])
    else:
        try:
            archive = await fetch_skill_archive(user_id, row)
        except skill_archive_storage.SkillArchiveStorageError as exc:
            raise storage_failed("read") from exc
    return Content(
        name=row["name"],
        description=row.get("description") or "",
        content_hash=row["content_hash"],
        archive=archive,
        file_count=int(row.get("file_count") or 0),
        source_kind="skill",
        source_workspace_id=workspace_id,
    )


async def from_archive(raw: bytes) -> Content:
    """A zip of a skill folder, checked as a person's upload is."""
    try:
        validated = await asyncio.to_thread(validate_skill_archive, raw, upload=True)
    except SkillValidationError as e:
        raise CatalogRefusal(400, "invalid_skill", str(e), code=e.code, **e.params) from e
    return Content(
        name=validated.name,
        description=validated.description,
        content_hash=validated.content_hash,
        archive=validated.canonical_zip,
        file_count=validated.file_count,
        source_kind="upload",
    )


async def _require_next(
    viewer: Viewer,
    item: Mapping[str, Any],
    content: Content,
    expected: Mapping[str, Any] | None,
    *,
    conn: Any = None,
) -> None:
    """Refuse unless ``content`` may be the item's next version: the viewer
    maintains the item or admins the organization, it is as the caller
    expects (``expected``, ``edit.require_unchanged``; a newer version is
    named as such), and ``content`` differs from its last version. The
    precheck and the transaction each run it on the item as they read it.
    An item the viewer may not see is refused naming no one, since its name
    is still taken."""
    if not rights.may_see(viewer, item):
        raise CatalogRefusal(
            409, "name_taken",
            "Your organization already has a skill by this name. Choose another name.",
        )
    if not rights.may_maintain(viewer, item):
        maintainers = await db.list_maintainers(item["item_id"], conn=conn)
        names = [m["name"] or m["email"] or "" for m in maintainers]
        raise CatalogRefusal(
            403, "not_maintainer",
            "Someone else maintains this skill in your organization. Ask a maintainer to add you.",
            maintainers=[n for n in names if n],
        )
    last = (expected or {}).get("last_version")
    if last is not None and last != item["last_version"]:
        raise CatalogRefusal(
            409, "changed", "A newer version was published since you looked.",
            last_version=item["last_version"],
        )
    require_unchanged(item, expected)
    if item["last_hash"] == content.content_hash:
        raise CatalogRefusal(409, "unchanged", "This is the same as the latest version.")


async def precheck(
    viewer: Viewer, content: Content, expected: Mapping[str, Any] | None
) -> dict[str, Any] | None:
    """Refuse up front what the transaction would refuse anyway, so neither
    an upload nor the user's OK is spent on it; the item of that name, if
    any."""
    if content.name in reserved_skill_names():
        raise CatalogRefusal(
            409, "reserved_name", f"{content.name} is the name of a built-in skill.",
            name=content.name,
        )
    item = await db.get_item_by_name(
        viewer.org_id, content.name, user_id=viewer.user_id, team_ids=viewer.team_ids,
        admin=viewer.admin,
    )
    if item is None:
        viewer.require_create()
        return None
    await _require_next(viewer, item, content, expected)
    return item


async def _store(viewer: Viewer, content: Content) -> tuple[str | None, bytes | None]:
    if skill_archive_storage.is_configured():
        try:
            key = await skill_archive_storage.store_catalog_archive(
                org_id=viewer.org_id, content=content.archive, content_hash=content.content_hash
            )
        except skill_archive_storage.SkillArchiveStorageError as exc:
            raise storage_failed("store") from exc
        return key, None
    if len(content.archive) > MAX_SKILL_INLINE_BLOB_BYTES:
        raise CatalogRefusal(
            400, "upload_too_large",
            "Object storage is not configured on this deployment; skill archives are "
            f"limited to {MAX_SKILL_INLINE_BLOB_BYTES} bytes",
            size=len(content.archive), max=MAX_SKILL_INLINE_BLOB_BYTES,
        )
    return None, content.archive


async def publish(
    viewer: Viewer,
    content: Content,
    *,
    note: str,
    draft: bool,
    expected: Mapping[str, Any] | None = None,
) -> Published:
    """Write ``content`` as the next version of the item of its name.
    ``draft`` sets it as the draft; otherwise it goes live at once and any
    older draft is dropped. ``expected`` is the item as the caller acted on
    it, its ``last_version`` included (``edit.require_unchanged``): a
    rollback moves the live version without a new one."""
    await precheck(viewer, content, expected)
    key, blob = await _store(viewer, content)
    write = db.write_item_by_name(
        viewer.org_id, content.name, viewer.user_id, create=viewer.can_create
    )
    # With no item and nothing to create one, the refusal is the policy's.
    async with held(write, viewer.user_id, missing=viewer.require_create) as edit:
        tx = edit.tx
        if tx.created:
            await tx.add_maintainer(viewer.user_id, viewer.user_id)
        await _require_next(viewer, tx.item, content, expected, conn=tx.conn)
        version = await tx.add_version(
            note=note,
            publisher_id=viewer.user_id,
            description=content.description,
            content_hash=content.content_hash,
            archive_key=key,
            archive_blob=blob,
            archive_bytes=len(content.archive),
            file_count=content.file_count,
            source_kind=content.source_kind,
            source_workspace_id=content.source_workspace_id,
        )
        if draft:
            await tx.set_pointers(draft=version)
        else:
            # A draft older than what goes live now is never what anyone wants
            # promoted: making it live is a rollback, which stays possible.
            await tx.set_pointers(live=version, draft=None)
        action = (
            Action.CATALOG_PUBLISHED if tx.created
            else Action.CATALOG_DRAFT_PUBLISHED if draft
            else Action.CATALOG_VERSION_PUBLISHED
        )
        edit.record(action, version=version, draft=draft, note=note[:200])
    row = await db.get_item(
        tx.item_id, user_id=viewer.user_id, team_ids=viewer.team_ids, admin=viewer.admin
    )
    assert row is not None
    return Published(views.summary(viewer, row), version, tx.created)
