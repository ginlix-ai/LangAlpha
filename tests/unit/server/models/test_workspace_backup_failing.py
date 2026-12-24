"""When a workspace's failing backups are still its owner's news.

The row keeps a failure until a complete backup clears it; the response
hides it for each reason it stopped mattering before then.
"""

from datetime import datetime, timedelta, timezone

import pytest

from src.server.models.workspace import FilesBackupFailing, files_backup_failing

FAILED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def _row(**overrides):
    return {
        "files_backup_failed_at": FAILED_AT,
        "files_backup_error": "result_too_large",
        "files_backed_up_at": FAILED_AT - timedelta(days=2),
        "files_restore_offered_at": None,
        "files_restore_incomplete": False,
        "computer_files_backup": True,
        **overrides,
    }


def test_a_standing_failure_is_news():
    assert files_backup_failing(_row()) == FilesBackupFailing(
        since=FAILED_AT, reason="result_too_large"
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"files_backup_failed_at": None, "files_backup_error": None},
        {"computer_files_backup": False},
        {"files_backed_up_at": FAILED_AT},
        {"files_backed_up_at": FAILED_AT + timedelta(minutes=5)},
        {"files_restore_offered_at": FAILED_AT + timedelta(hours=1)},
    ],
    ids=[
        "none-recorded",
        "backups-off",
        "backed-up-at-the-failure",
        "backed-up-since",
        "held-for-a-restore-offer",
    ],
)
def test_a_failure_that_stopped_mattering_is_not(overrides):
    assert files_backup_failing(_row(**overrides)) is None


def test_an_offer_beside_an_owed_restore_holds_nothing():
    """A restore owed runs regardless of the offer, so the pass is not held
    (``folder_waits_on_owner``) and its failure stays news."""
    row = _row(files_restore_offered_at=FAILED_AT, files_restore_incomplete=True)
    assert files_backup_failing(row) is not None


@pytest.mark.parametrize(
    "overrides",
    [{"computer_files_backup": None}, {"files_backed_up_at": None}],
    ids=["switch-not-read", "never-backed-up"],
)
def test_only_what_the_row_says_hides_it(overrides):
    """A read that did not join the computer is no evidence backups are off."""
    assert files_backup_failing(_row(**overrides)) is not None


def test_a_code_this_build_does_not_know_reads_as_failed():
    failing = files_backup_failing(_row(files_backup_error="disk_full"))
    assert failing is not None and failing.reason == "failed"


def test_the_response_carries_the_verdict_not_the_columns():
    from src.server.app.workspaces import workspace_response

    now = datetime.now(timezone.utc)
    row = _row(
        workspace_id="00000000-0000-0000-0000-000000000001",
        user_id="u1",
        name="Notes",
        status="running",
        created_at=now,
        updated_at=now,
    )
    body = workspace_response(row).model_dump(mode="json")
    assert body["files_backup_failing"] == {
        "since": "2026-12-01T09:00:00Z",
        "reason": "result_too_large",
    }
    assert "files_backup_failed_at" not in body and "files_backup_error" not in body
    off = workspace_response({**row, "computer_files_backup": False}).model_dump(mode="json")
    assert off["files_backup_failing"] is None
