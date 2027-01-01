"""Tests for conversation / thread management Pydantic models.

Covers models in src/server/models/conversation.py including thread list
items, messages, share permissions, feedback and thread update requests.
"""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.server.models.conversation import (
    FeedbackRequest,
    SharePermissions,
    ThreadExternalIdRequest,
    ThreadUpdateRequest,
    WorkspaceThreadListItem,
)


NOW = datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# WorkspaceThreadListItem
# ---------------------------------------------------------------------------


class TestWorkspaceThreadListItem:
    """Thread list item validation."""

    def test_required_fields(self):
        with pytest.raises(ValidationError) as exc_info:
            WorkspaceThreadListItem(
                thread_id="t-1",
                current_status="running",
                created_at=NOW,
                updated_at=NOW,
            )
        errors = exc_info.value.errors()
        assert any(e["loc"] == ("workspace_id",) for e in errors)


# ---------------------------------------------------------------------------
# SharePermissions model_validator
# ---------------------------------------------------------------------------


class TestSharePermissions:
    """SharePermissions auto-corrects allow_download -> allow_files."""

    def test_defaults(self):
        perms = SharePermissions()
        assert perms.allow_files is False
        assert perms.allow_download is False

    def test_download_implies_files(self):
        perms = SharePermissions(allow_download=True, allow_files=False)
        assert perms.allow_files is True
        assert perms.allow_download is True

    def test_files_without_download(self):
        perms = SharePermissions(allow_files=True, allow_download=False)
        assert perms.allow_files is True
        assert perms.allow_download is False


# ---------------------------------------------------------------------------
# FeedbackRequest
# ---------------------------------------------------------------------------


class TestFeedbackRequest:
    """FeedbackRequest rating pattern validation."""

    def test_thumbs_up(self):
        req = FeedbackRequest(turn_index=0, rating="thumbs_up")
        assert req.rating == "thumbs_up"

    def test_thumbs_down(self):
        req = FeedbackRequest(turn_index=1, rating="thumbs_down")
        assert req.consent_human_review is False

    def test_invalid_rating(self):
        with pytest.raises(ValidationError):
            FeedbackRequest(turn_index=0, rating="neutral")


# ---------------------------------------------------------------------------
# ThreadUpdateRequest
# ---------------------------------------------------------------------------


class TestThreadUpdateRequest:
    """ThreadUpdateRequest title constraint (rename only)."""

    def test_valid_title(self):
        req = ThreadUpdateRequest(title="My Thread")
        assert req.title == "My Thread"

    def test_title_too_long(self):
        with pytest.raises(ValidationError):
            ThreadUpdateRequest(title="x" * 256)

    def test_empty_allowed(self):
        req = ThreadUpdateRequest()
        assert req.title is None


# ---------------------------------------------------------------------------
# ThreadExternalIdRequest
# ---------------------------------------------------------------------------


class TestThreadExternalIdRequest:
    """ThreadExternalIdRequest — both fields required and non-empty."""

    def test_valid(self):
        req = ThreadExternalIdRequest(platform="telegram", external_id="chat:42")
        assert req.platform == "telegram"
        assert req.external_id == "chat:42"

    def test_platform_required(self):
        with pytest.raises(ValidationError):
            ThreadExternalIdRequest(external_id="chat:42")

    def test_external_id_required(self):
        with pytest.raises(ValidationError):
            ThreadExternalIdRequest(platform="telegram")

    def test_empty_rejected(self):
        with pytest.raises(ValidationError):
            ThreadExternalIdRequest(platform="", external_id="")

    def test_platform_too_long(self):
        with pytest.raises(ValidationError):
            ThreadExternalIdRequest(platform="x" * 51, external_id="chat:42")

    def test_external_id_too_long(self):
        with pytest.raises(ValidationError):
            ThreadExternalIdRequest(platform="telegram", external_id="x" * 256)
