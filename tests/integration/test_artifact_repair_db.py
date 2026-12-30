"""Which shared links a file repair can update, against PostgreSQL."""

import hashlib

import pytest

from src.server.database import artifacts

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


def _files(*paths: str) -> list[artifacts.VersionFile]:
    return [
        artifacts.VersionFile(p, hashlib.sha256(b"x").hexdigest(), 1, "text/html", b"x")
        for p in paths
    ]


async def test_only_another_links_automatically_updated_files_count(
    seed_workspace, test_user_id
):
    ws = str(seed_workspace["workspace_id"])
    private = await artifacts.ensure_record(ws, "file", "private.html")
    other = await artifacts.ensure_record(ws, "file", "other.html")
    paths = [private.path, "style.css"]
    await artifacts.publish_version(
        user_id=test_user_id,
        artifact_id=other.artifact_id,
        read=artifacts.ReadBasis.of(other),
        shown=artifacts.Shown.of(other),
        files=_files(other.path, private.path),
        title=None,
        label=None,
        keep_updated=False,
        loaded_files=[],
        left_out_files=[],
    )
    assert not await artifacts.shared_on_other_auto_link(private, paths)
    await artifacts.set_keep_updated(
        user_id=test_user_id,
        artifact_id=other.artifact_id,
        keep_updated=True,
    )
    assert await artifacts.shared_on_other_auto_link(private, paths)
    assert not await artifacts.shared_on_other_auto_link(other, paths)
    assert not await artifacts.shared_on_other_auto_link(private, ["style.css"])
    frozen = await artifacts.set_left_out(
        other,
        user_id=test_user_id,
        path=private.path,
        left_out=True,
        cap=10,
    )
    assert not await artifacts.shared_on_other_auto_link(private, paths)
    # A kept page walks its references again. An optional link can become
    # a required iframe even while the old exclusion is still on the row.
    await artifacts.keep_version(
        user_id=test_user_id,
        artifact_id=other.artifact_id,
        read=artifacts.ReadBasis.of(frozen),
        files=_files(other.path, private.path),
        title=None,
        loaded_files=[],
    )
    assert await artifacts.shared_on_other_auto_link(private, paths)
    await artifacts.stop_keeping(user_id=test_user_id, artifact_id=other.artifact_id)
    assert not await artifacts.shared_on_other_auto_link(private, paths)


async def test_legacy_link_can_update_on_first_view_or_when_kept(
    seed_workspace, test_user_id, test_db_pool
):
    ws = str(seed_workspace["workspace_id"])
    private = await artifacts.ensure_record(ws, "file", "private.html")
    other = await artifacts.ensure_record(ws, "file", "legacy.html")
    paths = [other.path, private.path]
    # A share from before versions has a reviewed list but no visitor version.
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE share_links SET shared_at = NOW(), files = %s, keep_updated = TRUE "
            "WHERE artifact_id = %s",
            (paths, other.artifact_id),
        )
    assert await artifacts.shared_on_other_auto_link(private, [private.path])
    await artifacts.refuse_legacy(artifact_id=other.artifact_id, code="too_many_bytes")
    assert not await artifacts.shared_on_other_auto_link(private, [private.path])

    # The refusal blocks a first view, but a later turn can publish a kept
    # page once its files fit again.
    kept = await artifacts.keep_version(
        user_id=test_user_id,
        artifact_id=other.artifact_id,
        read=artifacts.ReadBasis.of(other),
        files=_files(*paths),
        title=None,
        loaded_files=[],
    )
    assert kept.artifact.shared_seq == 0 and kept.artifact.follows_turns
    assert await artifacts.shared_on_other_auto_link(private, [private.path])
    await artifacts.set_keep_updated(
        user_id=test_user_id, artifact_id=other.artifact_id, keep_updated=False
    )
    assert not await artifacts.shared_on_other_auto_link(private, [private.path])
