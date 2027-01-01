"""Key format, size cap and registry SQL for workspace file blobs. Import-free by design.

Split out of :mod:`workspace_file_blobs` so the operator scripts under
``scripts/ops/`` can share these definitions rather than keep a second copy in
sync by hand. That module imports ``database.pool`` -> ``src.config.env`` ->
``load_dotenv()``, which would silently retarget a mutating script at whatever
``.env`` happens to be on disk. Nothing here imports anything but ``re``, so
both sides can agree on one definition.
"""

from __future__ import annotations

import re

BLOB_KEY_PREFIX = "blobs/"

# Where a browser's upload into a workspace is assembled before the sandbox
# pulls it into the folder. Nothing outlives that pull here: the object is
# deleted once the file is placed, and the next backup stores the file under
# ``blobs/`` like any other.
UPLOAD_KEY_PREFIX = "uploads/"

# Where a chat attachment waits for the turn that sends it, and stays after:
# the object is the copy the thread's history shows.
ATTACHMENT_KEY_PREFIX = "attachments/"

# Where a pack keeps the files its own rows name, for as long as those rows
# are kept. Under ``blobs/`` so the rule that keeps that prefix off the public
# URL base covers these too. No sweep deletes them: each one goes by
# ``workspace_file_blobs``, which has no row for them.
PACK_FILE_KEY_PREFIX = f"{BLOB_KEY_PREFIX}pack-files/"

# One blob backs files with different names and MIME types, so any per-file
# content type would be write-order-dependent and wrong for some referrer.
# Serving derives Content-Type from the file's extension instead.
BLOB_CONTENT_TYPE = "application/octet-stream"

# A workspace is a filesystem, so its disk is the size limit and the direct
# path carries no cap of its own: bytes stream from the sandbox to the store
# and nothing in between holds them. What remains are the two paths that
# cannot stream, each bounded by the thing that actually constrains it. Both
# are passed explicitly to the storage facade so its shared
# STORAGE_MAX_UPLOAD_SIZE default (10MB, sized for avatars and charts) can't
# reject a file the sync path already accepted.

# Relay materializes the whole file in this process: the sandbox runtime's
# ``download_file`` returns ``bytes``, so the bound is server memory. Files in
# flight are bounded separately and by weight; see RELAY_MAX_INFLIGHT_BYTES.
RELAY_MAX_BYTES = 256 * 1024 * 1024

# Inline bytes land in a Postgres ``BYTEA``, hard-capped at 1GB by the wire
# protocol and painful long before it. This is the number this module has
# always carried, now applied only to the path it was actually sized for.
INLINE_MAX_BYTES = 100 * 1024 * 1024

# Garbage-collection windows, shared with scripts/ops/report_orphan_blobs.py.
# A blob is condemned after GC_GRACE_DAYS with no reference and no writer
# touch, and its object is deleted GC_CONDEMNED_GRACE_HOURS after that. Any
# sync that saw the row as live before condemnation has long since committed
# or failed by the time the object goes.
GC_GRACE_DAYS = 7
GC_CONDEMNED_GRACE_HOURS = 24

# A real SHA-256 hexdigest. The object key is derived from the digest, so
# anything that isn't a clean digest must never reach the store as a key.
_SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")

# A user id as the store sees it: one path segment, no separators, no dots
# leading it. ``workspaces.user_id`` is free text up to 255 characters, so
# the shape is checked here rather than assumed.
_USER_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@+-]{0,254}\Z")

_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")


class BlobError(Exception):
    """Base class for workspace file blob failures."""


def blob_key(user_id: str, sha256: str) -> str:
    """Return the object key for one user's copy of a digest.

    Keys are scoped per user so a presigned URL, and any sandbox holding
    one, can only ever name objects under its own user; identical bytes
    held by two users are two objects. Both segments are validated, since
    the key is built from them and nothing else.
    """
    if not user_id or not _USER_ID_RE.match(user_id):
        msg = f"Refusing to build a blob key for a malformed user id: {user_id!r}"
        raise BlobError(msg)
    if not sha256 or not _SHA256_RE.match(sha256):
        msg = f"Refusing to build a blob key for a non-digest: {sha256!r}"
        raise BlobError(msg)
    return f"{BLOB_KEY_PREFIX}{user_id}/{sha256}"


def pack_file_key(pack: str, user_id: str, sha256: str) -> str:
    """Return the object key of a file ``pack`` keeps for one user: the same
    bytes are the same object, however many of its rows name them."""
    if not pack.isidentifier():
        msg = f"Refusing to build a pack file key for a malformed pack: {pack!r}"
        raise BlobError(msg)
    return f"{PACK_FILE_KEY_PREFIX}{pack}/{blob_key(user_id, sha256).removeprefix(BLOB_KEY_PREFIX)}"


def upload_key(user_id: str, upload_id: str) -> str:
    """Return the object key a workspace upload is assembled under.

    Scoped per user, as :func:`blob_key` is, so the part URLs a browser holds
    can only ever name its own user's objects. ``upload_id`` is the server's
    own UUID, checked anyway because the key is built from it.
    """
    if not user_id or not _USER_ID_RE.match(user_id):
        msg = f"Refusing to build an upload key for a malformed user id: {user_id!r}"
        raise BlobError(msg)
    if not _UUID_RE.match(upload_id or ""):
        msg = f"Refusing to build an upload key for a non-UUID: {upload_id!r}"
        raise BlobError(msg)
    return f"{UPLOAD_KEY_PREFIX}{user_id}/{upload_id}"


def attachment_key(attachment_id: str, name: str) -> str:
    """Return the object key a chat attachment is stored under.

    Not scoped per user, unlike the keys above: the thread's history links to
    the object directly, and the unguessable id is what keeps that link
    private. The name is kept so the link downloads under it, made one safe
    path segment.
    """
    if not _UUID_RE.match(attachment_id or ""):
        msg = f"Refusing to build an attachment key for a non-UUID: {attachment_id!r}"
        raise BlobError(msg)
    lines = name.splitlines()
    segment = (lines[0].strip()[:120] if lines else "").replace("/", "_") or "file"
    return f"{ATTACHMENT_KEY_PREFIX}{attachment_id}/{segment}"


# --- registry SQL -------------------------------------------------------------
#
# The statements a writer and the sweep have to agree on, character for
# character. The backfill script runs the same protocol as the app; a second
# hand-copy of any of these is how the two silently diverge.

# Registry upsert shared by every writer. Reviving a condemned row is the
# writer's half of the protocol: its upload precedes this statement, so a
# revived row always has an object behind it again.
REGISTER_SQL = """
    INSERT INTO workspace_file_blobs (user_id, sha256, byte_len)
    VALUES (%s, %s, %s)
    ON CONFLICT (user_id, sha256) DO UPDATE
        SET condemned_at = NULL,
            last_referenced_at = NOW()
"""

# A writer's claim on a condemned row, ordered before its upload. Restamping
# condemned_at takes the row out of the reap's grace predicate for another
# GC_CONDEMNED_GRACE_HOURS; if the reap already holds the row lock this
# blocks, then matches nothing, and the writer inserts fresh after uploading.
CLAIM_SQL = """
    UPDATE workspace_file_blobs
       SET condemned_at = NOW()
     WHERE user_id = %s AND sha256 = ANY(%s) AND condemned_at IS NOT NULL
"""

# Every column a row can reference a blob through: a manifest row's own object
# or the pack chunk it is a member of, a stored thread transcript file, a
# file of a published artifact version, and a Drive file's bytes.
# Written against a ``workspace_file_blobs b``; the condemn pass, the reap
# re-check and the orphan report must agree on it exactly. A row references a
# registry entry only under the same user, since that user's object is the
# one the row's bytes are in. One EXISTS per column rather than one OR so each
# side can use its own index.
REFERENCED_SQL = (
    "(EXISTS (SELECT 1 FROM workspace_files f"
    " JOIN workspaces w ON w.workspace_id = f.workspace_id"
    " WHERE f.blob_sha256 = b.sha256 AND w.user_id = b.user_id)"
    " OR EXISTS (SELECT 1 FROM workspace_files f"
    " JOIN workspaces w ON w.workspace_id = f.workspace_id"
    " WHERE f.pack_sha256 = b.sha256 AND w.user_id = b.user_id)"
    " OR EXISTS (SELECT 1 FROM thread_transcript_files t"
    " WHERE t.sha256 = b.sha256 AND t.user_id = b.user_id)"
    " OR EXISTS (SELECT 1 FROM artifact_version_files a"
    " WHERE a.sha256 = b.sha256 AND a.user_id = b.user_id)"
    " OR EXISTS (SELECT 1 FROM drive_contents d"
    " WHERE d.blob_user_id = b.user_id AND d.sha256 = b.sha256))"
)

# The manifest side of the same relation: an unaliased ``workspace_files``
# predicate for a row whose bytes live in object storage. It enumerates the
# same two ``workspace_files`` columns as REFERENCED_SQL, so a third one
# there has to land in both.
BLOB_BACKED_SQL = "(blob_sha256 IS NOT NULL OR pack_sha256 IS NOT NULL)"
