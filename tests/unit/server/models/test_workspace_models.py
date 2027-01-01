"""Tests for workspace Pydantic models.

Validates field constraints and enum values of the workspace request
models in src/server/models/workspace.py.
"""

import uuid

import pytest
from pydantic import ValidationError

from src.server.models.workspace import (
    WorkspaceCreate,
    WorkspaceReorderItem,
    WorkspaceReorderRequest,
    WorkspaceStatus,
    WorkspaceUpdate,
)


# ---------------------------------------------------------------------------
# WorkspaceStatus enum
# ---------------------------------------------------------------------------


class TestWorkspaceStatus:
    """Verify enum members and string compatibility."""

    def test_all_expected_values(self):
        expected = {
            "creating",
            "starting",
            "running",
            "stopping",
            "stopped",
            "error",
            "deleted",
            "unbound",
        }
        actual = {s.value for s in WorkspaceStatus}
        assert actual == expected

    def test_str_enum_comparison(self):
        assert WorkspaceStatus.RUNNING == "running"
        assert WorkspaceStatus.ERROR == "error"


# ---------------------------------------------------------------------------
# WorkspaceCreate
# ---------------------------------------------------------------------------


class TestWorkspaceCreate:
    """WorkspaceCreate construction and validation."""

    def test_name_too_short(self):
        with pytest.raises(ValidationError) as exc_info:
            WorkspaceCreate(name="")
        errors = exc_info.value.errors()
        assert any(e["type"] == "string_too_short" for e in errors)

    def test_name_too_long(self):
        with pytest.raises(ValidationError):
            WorkspaceCreate(name="x" * 256)

    def test_description_too_long(self):
        with pytest.raises(ValidationError):
            WorkspaceCreate(name="ok", description="d" * 1001)

    def test_name_required(self):
        with pytest.raises(ValidationError) as exc_info:
            WorkspaceCreate()
        errors = exc_info.value.errors()
        assert any(e["loc"] == ("name",) for e in errors)


# ---------------------------------------------------------------------------
# WorkspaceUpdate
# ---------------------------------------------------------------------------


class TestWorkspaceUpdate:
    """WorkspaceUpdate allows partial updates (all fields optional)."""

    def test_empty_update(self):
        """A field left out is None, which the write leaves alone: any other
        default would change it on every rename."""
        wu = WorkspaceUpdate()
        assert wu.name is None
        assert wu.description is None
        assert wu.config is None
        assert wu.is_pinned is None

    def test_name_min_length_constraint(self):
        with pytest.raises(ValidationError):
            WorkspaceUpdate(name="")


# ---------------------------------------------------------------------------
# WorkspaceReorderItem / WorkspaceReorderRequest
# ---------------------------------------------------------------------------


class TestWorkspaceReorder:
    """Reorder models validate UUID and sort_order constraints."""

    def test_valid_reorder_item(self):
        uid = uuid.uuid4()
        item = WorkspaceReorderItem(workspace_id=uid, sort_order=5)
        assert item.workspace_id == uid
        assert item.sort_order == 5

    def test_negative_sort_order(self):
        with pytest.raises(ValidationError):
            WorkspaceReorderItem(workspace_id=uuid.uuid4(), sort_order=-1)

    def test_reorder_request_non_empty(self):
        uid = uuid.uuid4()
        req = WorkspaceReorderRequest(
            items=[WorkspaceReorderItem(workspace_id=uid, sort_order=0)]
        )
        assert len(req.items) == 1

    def test_reorder_request_empty_list(self):
        with pytest.raises(ValidationError):
            WorkspaceReorderRequest(items=[])
