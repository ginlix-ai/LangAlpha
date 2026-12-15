"""A version's archive, wherever it is kept."""

from __future__ import annotations

from src.server.database import org_catalog as db
from src.server.services import skill_archive_storage
from src.server.services.org_catalog.errors import no_version, storage_failed


async def version_archive(item_id: str, version: int) -> bytes:
    """The version's zip, inline or from object storage."""
    row = await db.get_version(item_id, version)
    if row is None:
        raise no_version(f"This skill has no version {version}.")
    if row["archive_blob"] is not None:
        return bytes(row["archive_blob"])
    try:
        return await skill_archive_storage.fetch_archive(row["archive_key"])
    except skill_archive_storage.SkillArchiveStorageError as exc:
        raise storage_failed("read") from exc
