"""Artifacts: a workspace file's record, its published versions, and the owner's
comments on it.

The record is the file's ``share_links`` row (migration 101), so a file has one
``/a/`` code whether or not it was ever shared. Rows are made on first need:
the agent writing the file (its creator), a comment, a binding or a publish.
Ownership is the workspace's: every read and write keyed by ``artifact_id``
joins the workspace and checks its user.

A chart has a record too, keyed by its chart id, which holds comments and
nothing else: no file, so no version, share or creator. Its comments go only
to threads in its own workspace, since nothing outside it reads that chart.
A Drive file has one in its owner's Home, keyed by its entry id, which
follows the file wherever it moves. Shared, a Drive file has a link of its own
as well, which its space owns rather than a workspace (migration 183).

A version is cut in one transaction under the record's row lock, which also
numbers comments, so two publishes never take one ``seq`` and two comments
never take one pin. A shared record's ``files`` is always its shared
version's paths (``shared_seq``, which a kept record's turns can leave
behind the latest), which 049's check reads.

Every change to a comment's messages locks the comment row first, so its
``delivery`` stays true to them across workers: ``sent`` exactly when none of
the owner's messages in it is unsent. The lock also orders the thread: each
message takes the next ``seq`` once it holds the lock, so seq order is commit
order, which ``created_at`` (the transaction's start) is not.

Where a comment goes is a thread the owner may send it to: theirs, not
archived, and in the artifact's workspace or, for a file, the owner's Home,
whose Chief of Staff reaches every workspace's files (``routing.destination_sql``).
A sent message names the thread it went to, and only that thread's agent may
answer the comment.

How far the owner has read a comment is a cursor in
``artifact_comment_reads``, never on the comment row, since reading is not an
edit. The agent's messages past it are unread; the owner's own never are,
because writing one moves the cursor to it.

``records`` is the row itself, ``routing`` where comments go,
``versions`` publishing, ``comments`` the owner's side of a comment and
``delivery`` a chat send carrying comments to the agent and its answer.
"""

from src.server.database.artifacts.comments import (
    Comment,
    CommentConflict,
    CommentCounts,
    CommentMessage,
    CommentNotFound,
    DeletedComment,
    Delivery,
    Status,
    add_owner_message,
    edit_owner_message,
    comment_counts,
    create_comment,
    delete_comment,
    drive_comment_counts,
    list_comments,
    list_queued_comments,
    mark_artifact_read,
    mark_comment_read,
    update_comment,
)
from src.server.database.artifacts.delivery import (
    AgentReply,
    Claim,
    ClaimedComment,
    add_agent_reply,
    claim_comments,
    confirm_claim,
    list_abandoned_claims,
    release_claim,
    release_unread,
    release_unread_send,
)
from src.server.database.artifacts.routing import (
    CommentDestination,
    DestinationRule,
    DestinationBot,
    Destinations,
    DestinationThread,
    DestinationUnavailable,
    HOME_KINDS,
    PickableThread,
    bind,
    destination_threads,
    destinations,
    unbind,
)
from src.server.database.artifacts.records import (
    ARTIFACT_COLUMNS,
    Artifact,
    ArtifactNotFound,
    SharingChanged,
    Shown,
    RecordKind,
    artifact_from_row,
    artifact_workspace_id,
    clip_title,
    ensure_drive_link,
    ensure_record,
    find_drive_link,
    find_record,
    get_artifact,
    list_chart_records,
    list_drive_links,
    list_kept_updated,
    one_line,
    record_creator,
    release_unlisted,
    set_audience,
    set_keep_updated,
    set_left_out,
    shared_on_other_auto_link,
    spaces_behind,
    stop_keeping,
    unshare,
)
from src.server.database.artifacts.versions import (
    KEEP_UPDATED_VERSIONS,
    LeftOutChanged,
    Origin,
    PublishResult,
    FileReplaced,
    HeldFile,
    ReadBasis,
    VersionMoved,
    StoredVersionFile,
    Version,
    VersionFile,
    carried_now,
    get_shared_version_file,
    get_version,
    get_version_file,
    get_held_files,
    list_versions,
    keep_version,
    legacy_version,
    looked_at,
    publish_version,
    refuse_legacy,
    shared_version_files,
    turn_version,
    visitors_follow_turn,
)

__all__ = [
    "ARTIFACT_COLUMNS",
    "KEEP_UPDATED_VERSIONS",
    "AgentReply",
    "Artifact",
    "ArtifactNotFound",
    "Claim",
    "ClaimedComment",
    "Comment",
    "CommentConflict",
    "CommentCounts",
    "CommentDestination",
    "CommentMessage",
    "CommentNotFound",
    "DeletedComment",
    "Delivery",
    "DestinationBot",
    "DestinationRule",
    "DestinationThread",
    "DestinationUnavailable",
    "Destinations",
    "HOME_KINDS",
    "LeftOutChanged",
    "Origin",
    "PickableThread",
    "PublishResult",
    "FileReplaced",
    "HeldFile",
    "ReadBasis",
    "RecordKind",
    "SharingChanged",
    "Shown",
    "VersionMoved",
    "Status",
    "StoredVersionFile",
    "Version",
    "VersionFile",
    "add_agent_reply",
    "add_owner_message",
    "edit_owner_message",
    "artifact_from_row",
    "artifact_workspace_id",
    "bind",
    "carried_now",
    "claim_comments",
    "clip_title",
    "comment_counts",
    "confirm_claim",
    "create_comment",
    "delete_comment",
    "destination_threads",
    "destinations",
    "drive_comment_counts",
    "ensure_drive_link",
    "ensure_record",
    "find_drive_link",
    "find_record",
    "get_artifact",
    "get_shared_version_file",
    "get_version",
    "get_version_file",
    "get_held_files",
    "list_chart_records",
    "list_comments",
    "list_drive_links",
    "list_kept_updated",
    "list_queued_comments",
    "list_versions",
    "looked_at",
    "mark_artifact_read",
    "mark_comment_read",
    "one_line",
    "keep_version",
    "legacy_version",
    "publish_version",
    "record_creator",
    "release_unlisted",
    "refuse_legacy",
    "turn_version",
    "visitors_follow_turn",
    "list_abandoned_claims",
    "release_claim",
    "release_unread",
    "release_unread_send",
    "set_audience",
    "set_keep_updated",
    "set_left_out",
    "shared_on_other_auto_link",
    "shared_version_files",
    "spaces_behind",
    "stop_keeping",
    "unbind",
    "unshare",
    "update_comment",
]
