"""The ``pack`` marker skips what a session leaves out, and nothing else."""

from __future__ import annotations

import pytest

import src.packs as packs
from tests.unit.packs.deployment import pytest_collection_modifyitems


class _Item:
    def __init__(self, *marks: pytest.Mark) -> None:
        self.nodeid = "tests/x.py::test"
        self.marks = list(marks)

    def iter_markers(self, name: str):
        return (mark for mark in self.marks if mark.name == name)

    def add_marker(self, mark) -> None:
        self.marks.append(mark.mark)

    def skip_reason(self) -> str | None:
        return next((m.kwargs["reason"] for m in self.iter_markers("skip")), None)


def _pack(*names: str) -> pytest.Mark:
    return pytest.mark.pack(*names).mark


@pytest.fixture
def session(monkeypatch):
    def _set(*names: str) -> None:
        monkeypatch.setattr(packs, "get_packs", lambda: names)

    return _set


def test_a_test_needing_a_pack_the_session_leaves_out_is_skipped(session):
    session()
    item = _Item(_pack("finance"))
    pytest_collection_modifyitems(None, [item])
    assert item.skip_reason() == (
        "needs the finance pack, which this session does not run"
    )


def test_a_test_needing_a_running_pack_runs(session):
    session("finance")
    marked, unmarked = _Item(_pack("finance")), _Item()
    pytest_collection_modifyitems(None, [marked, unmarked])
    assert marked.skip_reason() is None
    assert unmarked.skip_reason() is None


def test_an_unmarked_test_runs_with_no_pack(session):
    session()
    item = _Item()
    pytest_collection_modifyitems(None, [item])
    assert item.skip_reason() is None


@pytest.mark.parametrize("mark", [_pack("nosuchpack"), _pack()])
def test_a_mark_naming_no_pack_on_disk_is_refused(session, mark):
    # A typo would otherwise skip the test in every session.
    session("finance")
    with pytest.raises(pytest.UsageError):
        pytest_collection_modifyitems(None, [_Item(mark)])
