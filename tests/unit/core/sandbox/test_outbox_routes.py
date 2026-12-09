"""An ended job's outbox split by the kind each line names.

``route_outbox`` hands each kind's lines to what takes it, in the order
written, reads a line naming no kind as a chart layer, keeps the cut for every
taker that got lines, and counts in its notes every line none took.
``take_routes`` calls each taker in turn, a taker that raises costing only its
own lines.
"""

from __future__ import annotations

import pytest
from chartkit.protocol import OUTBOX_KIND

from harness.core.sandbox.jobs import job_outbox
from harness.core.sandbox.jobs.outbox_routes import TakeFailed, route_outbox, take_routes
from harness.core.sandbox.jobs.protocol import Outbox


def _line(kind: str, **record) -> str:
    return job_outbox.outbox_line(kind, record)


def test_each_taker_gets_its_kinds_lines_in_the_order_written():
    lines = (
        _line("page", n=1),
        _line("layer", n=2),
        _line("page", n=3),
        '{"n": 4, "kind": "layer"}',
    )
    routed = route_outbox(Outbox(lines), {"page": "pages", "layer": "layers"})

    assert [(r.key, r.outbox.lines, r.kinds) for r in routed.routes] == [
        ("pages", (lines[0], lines[2]), ("page",)),
        ("layers", (lines[1], lines[3]), ("layer",)),
    ]
    assert routed.notes == ()


def test_a_taker_of_several_kinds_gets_them_together_and_equal_takers_are_one():
    take = ("p", "taker")
    lines = (_line("a"), _line("b"), _line("c"))
    routed = route_outbox(Outbox(lines), {"a": take, "b": ("p", "taker"), "c": "other"})

    assert [(r.key, r.outbox.lines, r.kinds) for r in routed.routes] == [
        (take, lines[:2], ("a", "b")),
        ("other", lines[2:], ("c",)),
    ]


def test_a_taker_that_cannot_be_hashed_is_routed_like_any_other():
    """A pack's taker written as a plain dataclass has no hash."""
    from dataclasses import dataclass

    @dataclass
    class Taker:
        name: str

    pages, notes = Taker("pages"), Taker("notes")
    lines = (_line("page"), _line("note"), _line("draft"))
    routed = route_outbox(Outbox(lines), {"page": pages, "draft": Taker("pages"), "note": notes})

    assert [(r.key, r.outbox.lines, r.kinds) for r in routed.routes] == [
        (pages, (lines[0], lines[2]), ("page", "draft")),
        (notes, (lines[1],), ("note",)),
    ]


def test_a_line_naming_no_kind_is_a_chart_layer_from_before_kinds():
    old, new = '{"id": "old"}', _line(OUTBOX_KIND, id="new")
    [route] = route_outbox(Outbox((old, new)), {OUTBOX_KIND: "layers"}).routes

    assert (route.key, route.outbox.lines, route.kinds) == ("layers", (old, new), (OUTBOX_KIND,))


def test_lines_none_take_are_counted_in_the_notes_not_dropped():
    lines = (_line("zz"), _line("zz"), _line("page"), "not json", "[1, 2]", '{"kind": 7}')
    routed = route_outbox(Outbox(lines), {"page": "pages"})

    assert [r.outbox.lines for r in routed.routes] == [(lines[2],)]
    assert routed.notes == (
        "2 records of kind 'zz' NOT published: nothing here takes that kind.",
        '3 records NOT published: not a JSON object naming its kind under "kind" '
        "(job_outbox.publish writes one).",
    )


def test_many_unknown_kinds_are_named_up_to_a_few_then_counted():
    notes = route_outbox(Outbox(tuple(_line(f"k{n}") for n in range(8))), {}).notes

    assert len(notes) == 6
    assert notes[-1] == "3 records of 3 more kinds NOT published: nothing here takes those kinds."


def test_a_cut_outbox_is_cut_for_every_taker_that_got_lines():
    lines = (_line("page"), _line("layer"))
    routed = route_outbox(Outbox(lines, truncated=True), {"page": "p", "layer": "l", "x": "x"})

    assert [(r.key, r.outbox.truncated) for r in routed.routes] == [("p", True), ("l", True)]
    assert routed.notes == ()


def test_a_cut_outbox_no_taker_got_lines_from_is_noted():
    routed = route_outbox(Outbox((_line("zz"),), truncated=True), {})

    assert routed.routes == ()
    assert routed.notes[-1] == (
        "Records past the first 4 MB this run published were cut off and NOT published."
    )
    assert route_outbox(Outbox(truncated=True), {}).notes == routed.notes[-1:]


@pytest.mark.asyncio
async def test_each_taker_is_called_in_turn_and_one_that_raises_costs_its_own_lines():
    async def call(taker, box):
        if taker == "broken":
            raise RuntimeError("bug")
        return (taker, box.lines)

    lines = (_line("bad"), _line("bad"), _line("good"), _line("zz"))
    taken, notes = await take_routes(Outbox(lines), {"bad": "broken", "good": "fine"}, call)

    assert [result for _, result in taken] == [
        TakeFailed(
            "2 records of kind 'bad' NOT published: they could not be processed. "
            "Publish them again in a moment."
        ),
        ("fine", (lines[2],)),
    ]
    assert notes == ("1 record of kind 'zz' NOT published: nothing here takes that kind.",)


def test_a_record_naming_its_kind_twice_goes_where_its_taker_reads_it():
    """Routing parses the line as its taker does, so the last ``kind`` wins
    whichever key comes first."""
    lines = (
        '{"kind": "page", "kind": "card", "n": 1}',
        '{"n": 2, "kind": "page", "kind": "card"}',
    )
    routed = route_outbox(Outbox(lines), {"page": "pages", "card": "cards"})

    assert [(r.key, r.outbox.lines) for r in routed.routes] == [("cards", lines)]


@pytest.mark.asyncio
async def test_a_taker_that_raises_on_a_cut_outbox_says_it_was_cut():
    async def call(taker, box):
        raise RuntimeError("bug")

    taken, notes = await take_routes(Outbox((_line("bad"),), truncated=True), {"bad": "broken"}, call)

    assert [result for _, result in taken] == [
        TakeFailed(
            "1 record of kind 'bad' NOT published: they could not be processed. "
            "Publish them again in a moment. Records past the first 4 MB this run "
            "published were cut off and NOT published."
        )
    ]
    assert notes == ()
