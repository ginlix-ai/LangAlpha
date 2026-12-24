"""How a comment's anchor of a pack's kind reads: worded by the pack that owns
the kind, running or not, and never over a base kind or another pack's."""

from __future__ import annotations

import pytest

from src.packs import Pack, PackError, ServerPart
from src.server.database.artifacts import ClaimedComment
from src.server.services.artifacts import anchors, comments


def _tide(anchor, place, parts):
    return ['<anchor kind="tide">', f"<height>{anchors.data(anchor['height'])}</height>", "</anchor>"]


def _worded(kind: str, render=_tide):
    return Pack(name=f"pack_{kind}", server=ServerPart(comment_anchors=lambda: {kind: render}))


def _text(anchor: dict) -> str:
    comment = ClaimedComment(
        comment_id="c-1", artifact_id="a-1", workspace_id="ws-1", kind="file",
        path="tides.md", place="tides.md", title=None, number=1, anchor=anchor,
        delivered=["why?"],
    )
    return comments.render_message("", [comment]).text


def test_a_packs_kind_reads_in_its_words(deploy):
    deploy("pack_tide", on_disk=[_worded("tide")])
    assert anchors.renderer("tide") is _tide
    assert '<anchor kind="tide">\n<height>&lt;2m</height>\n</anchor>' in _text({"kind": "tide", "height": "<2m"})


def test_a_pack_that_does_not_run_still_words_its_stored_comments(deploy):
    deploy(on_disk=[_worded("tide")])
    assert "<height>2m</height>" in _text({"kind": "tide", "height": "2m"})


def test_with_no_pack_on_disk_a_kind_reads_as_the_generic_anchor(deploy):
    deploy(on_disk=[])
    assert anchors.renderer("chart") is None
    assert "<anchor>\n<label>NVDA</label>\n</anchor>" in _text({"kind": "chart", "label": "NVDA", "marks": []})


def test_finance_words_a_chart_whether_or_not_it_runs(deploy, without_finance):
    from src.packs.finance.comment_anchors import RENDERERS

    assert anchors.renderer("chart") is RENDERERS["chart"]
    deploy("finance")
    assert anchors.renderer("chart") is RENDERERS["chart"]


@pytest.mark.parametrize("kind", sorted(anchors.BASE_KINDS))
def test_a_pack_wording_a_base_kind_is_refused(deploy, kind):
    deploy(on_disk=[_worded(kind)])
    with pytest.raises(PackError, match=f"words the comment anchor kind '{kind}', which is a base kind"):
        anchors.registry()


def test_two_packs_wording_one_kind_are_refused(deploy):
    deploy("pack_tide", on_disk=[_worded("tide"), Pack(name="other", server=ServerPart(comment_anchors=lambda: {"tide": _tide}))])
    with pytest.raises(PackError, match="'pack_tide' and 'other' both word the comment anchor kind 'tide'"):
        anchors.registry()


def test_the_base_kinds_are_the_ones_the_base_words():
    assert anchors.BASE_KINDS == set(comments._RENDERERS) | comments._ANCHOR_KINDS
