"""What a handed-off command's job left in its outbox, as its finalize stores
it: each kind's lines staged by the running pack that takes the kind, the
stagings joined, the caption's entries from chart layers alone, and each
part reported saved or not as the finalize says."""

from __future__ import annotations

import json

import pytest
from chartkit.protocol import OUTBOX_KIND

from harness.core.sandbox.jobs.protocol import Outbox
from src.packs import Pack, PackError, ServerPart
from src.server.pack_api.commands import StagedReport
from src.server.services.commands import outbox as command_outbox


class _Staged:
    def __init__(self, name: str, entries=None, unsaved: bool = False) -> None:
        self.name, self.entries, self.label = name, entries, name
        self.unsaved_report = f"{name} unsaved" if unsaved else None
        self.emitted = False

    @property
    def report(self) -> str:
        return f"{self.name} report"

    async def prepare(self):
        return None

    def emit(self) -> None:
        self.emitted = True


class _Taker:
    def __init__(self, staged, seen: list | None = None) -> None:
        self.staged, self.seen = staged, seen if seen is not None else []

    async def stage(self, outbox, workspace_id):
        self.seen.append((self.staged.name, outbox, workspace_id))
        return self.staged


def _line(kind: str, **record) -> str:
    return json.dumps({"kind": kind, **record})


def _pack(name: str, **takers) -> Pack:
    return Pack(name=name, server=ServerPart(command_outbox=lambda: takers))


@pytest.mark.asyncio
async def test_each_running_pack_stages_its_own_kinds_and_the_stagings_join(deploy):
    seen: list = []
    layers = _Staged("layers", entries=[{"id": "a"}], unsaved=True)
    pages = _Staged("pages")
    deploy(
        "charts",
        "pages",
        on_disk=[
            _pack("charts", **{OUTBOX_KIND: _Taker(layers, seen)}),
            _pack("pages", page=_Taker(pages, seen)),
        ],
    )
    lines = (_line("page"), _line(OUTBOX_KIND), _line("zz"), _line("page"))

    staged = await command_outbox.stage(Outbox(lines, truncated=True), "ws-1")

    assert seen == [
        ("pages", Outbox((lines[0], lines[3]), truncated=True), "ws-1"),
        ("layers", Outbox((lines[1],), truncated=True), "ws-1"),
    ]
    assert staged.parts == (pages, layers) and staged.caption is layers
    note = "1 record of kind 'zz' NOT published: nothing here takes that kind."
    assert staged.report([True, True]) == f"pages report\n\nlayers report\n\n{note}"
    assert staged.entries([True, True]) == [{"id": "a"}]
    staged.emit([True, True])
    assert layers.emitted and pages.emitted


@pytest.mark.asyncio
async def test_a_part_not_saved_says_so_gives_no_entries_and_streams_nothing(deploy):
    """The finalize prepares and stores each part on its own: one that was
    not saved reports its own unsaved text, or a generic one, and the rest
    stand."""
    layers = _Staged("layers", entries=[{"id": "a"}], unsaved=True)
    cards = _Staged("")
    deploy("both", on_disk=[_pack("both", **{OUTBOX_KIND: _Taker(layers), "card": _Taker(cards)})])
    staged = await command_outbox.stage(Outbox((_line(OUTBOX_KIND), _line("card"))), "ws-1")

    assert staged.report([False, True]) == "layers unsaved\n\n report"
    assert staged.entries([False, True]) is None
    assert staged.report([True, False]) == (
        "layers report\n\nThe records this run published could not be saved, so they "
        "were NOT published. Publish them again in a moment."
    )
    assert staged.entries([True, False]) == [{"id": "a"}]
    staged.emit([True, False])
    assert layers.emitted and not cards.emitted


@pytest.mark.asyncio
async def test_a_line_naming_no_kind_reaches_the_chart_layer_taker_with_the_typed_ones(deploy):
    """chartkit writes layers naming no kind: its lines and the typed ones
    reach the chart-layer taker in one staging, in the order written."""
    seen: list = []
    layers = _Staged("layers")
    deploy("charts", on_disk=[_pack("charts", **{OUTBOX_KIND: _Taker(layers, seen)})])
    lines = ('{"id": "old"}', _line(OUTBOX_KIND, id="new"))

    await command_outbox.stage(Outbox(lines), "ws-1")

    assert seen == [("layers", Outbox(lines), "ws-1")]


@pytest.mark.asyncio
async def test_only_the_chart_layer_kinds_staging_gives_the_captions_entries(deploy):
    """The row keeps one list of entries, which the caption draws as chart
    layers: another kind's entries are dropped, and the report says so."""
    cards = _Staged("cards", entries=[{"card": 1}])
    layers = _Staged("layers", entries=[{"id": "a"}])
    deploy(
        "charts",
        "cards",
        on_disk=[
            _pack("charts", **{OUTBOX_KIND: _Taker(layers)}),
            _pack("cards", card=_Taker(cards)),
        ],
    )
    staged = await command_outbox.stage(Outbox((_line("card"), _line(OUTBOX_KIND))), "ws-1")

    assert staged.entries([True, True]) == [{"id": "a"}]
    assert staged.report([True, True]) == (
        "cards report\n\nlayers report\n\nThe cards this run published are not shown "
        "on the command's card, which holds chart layers."
    )
    deploy("cards", on_disk=[_pack("cards", card=_Taker(cards))])
    staged = await command_outbox.stage(Outbox((_line("card"),)), "ws-1")
    assert staged.caption is None and staged.entries([True]) is None


@pytest.mark.asyncio
async def test_a_kind_whose_staging_fails_is_reported_and_the_rest_staged(deploy):
    class _Broken:
        async def stage(self, outbox, workspace_id):
            raise RuntimeError("bug")

    pages = _Staged("pages")
    deploy("both", on_disk=[_pack("both", bad=_Broken(), page=_Taker(pages))])

    staged = await command_outbox.stage(Outbox((_line("bad"), _line("page"))), "ws-1")

    failed = StagedReport(
        "1 record of kind 'bad' NOT published: they could not be processed. "
        "Publish them again in a moment."
    )
    assert staged.parts == (failed, pages)
    assert await failed.prepare() is None and failed.entries is None
    assert staged.report([True, True]) == f"{failed.report}\n\npages report"


def test_a_pack_giving_the_one_taker_of_contract_1_is_refused(deploy):
    old = Pack(name="old", server=ServerPart(command_outbox=lambda: _Taker(_Staged("old"))))
    with pytest.raises(PackError, match="'old' gives command_outbox as one taker.*contract 2"):
        deploy("old", on_disk=[old])


def test_a_kind_two_packs_on_disk_take_is_refused_whether_or_not_they_run(deploy):
    made = [_pack("one", page=_Taker(_Staged("one"))), _pack("two", page=_Taker(_Staged("two")))]
    refused = "the packs 'one' and 'two' both take the command outbox kind 'page'"
    with pytest.raises(PackError, match=refused):
        deploy("one", "two", on_disk=made)
    with pytest.raises(PackError, match=refused):
        deploy("one", on_disk=made)
    # A pack that does not run takes nothing.
    deploy("one", on_disk=[made[0], _pack("away", card=_Taker(_Staged("away")))])
    assert set(command_outbox.kind_takers()) == {"page"}


@pytest.mark.asyncio
async def test_with_no_pack_a_record_is_reported_untaken_and_nothing_stored(without_finance):
    assert await command_outbox.stage(Outbox(), "ws-1") is None
    staged = await command_outbox.stage(Outbox(('{"id": "x"}', "not json")), "ws-1")
    assert staged.parts == ()
    assert staged.report([]) == (
        "1 record of kind 'chart_layer' NOT published: nothing here takes that kind.\n\n"
        '1 record NOT published: not a JSON object naming its kind under "kind" '
        "(job_outbox.publish writes one)."
    )
    assert staged.entries([]) is None


@pytest.mark.asyncio
async def test_finance_stages_nothing_for_a_job_that_published_nothing(deploy):
    deploy("finance")
    assert await command_outbox.stage(Outbox(), "ws-1") is None
    staged = await command_outbox.stage(Outbox(('{"id": "x"}',)), "ws-1")
    [layers] = staged.parts
    assert staged.report([True]).startswith("Chart layer 'x' NOT published")
    assert staged.entries([True]) is None and await layers.prepare() is None


@pytest.mark.asyncio
async def test_a_report_carrying_a_lone_surrogate_is_stored_with_it_replaced(deploy):
    """A record's JSON can name an unpaired surrogate, which a pack's text can
    carry on: the report the finalize stores replaces it, so the end's write
    never fails on it."""
    class Pages:
        async def stage(self, outbox, workspace_id):
            return StagedReport("Found a\ud800b.")

    deploy("pages", on_disk=[_pack("pages", page=Pages())])
    staged = await command_outbox.stage(Outbox((_line("page"),)), "ws-1")

    report = staged.report([True])
    assert report == "Found a�b."
    report.encode("utf-8")
