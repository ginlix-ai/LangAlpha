"""Edit's answer to an old_string the file does not hold exactly.

A misquote of dashes or quotes alone is resolved by the backend to the one
place it names, under the same lock as its write; anything else gets the
closest lines the file holds now, numbered as Read numbers them, or the plain
answer where a window would not help. These run the Edit tool over the real
sandbox file code (``sandbox/files.py``) on an in-memory runtime, so the
backend's resolution and the tool's answer are tested together.
"""

from __future__ import annotations

import json
import random
import string
import time

import pytest

from harness.agent.backends.sandbox import SandboxBackend
from harness.agent.tools.edit_match import closest_window, not_found_error
from harness.agent.tools.file_ops import create_filesystem_tools
from harness.core.edit_resolution import SEARCH_MAX_CHARS, Resolution, fold, resolve_edit
from tests.unit.core.sandbox.test_file_write_locking import (
    WORK_DIR,
    _FakeRuntime,
    _make_sandbox,
)

PATH = f"{WORK_DIR}/notes.md"
NOTE = (
    "old_string differed from the file only in dashes or quotes; "
    "new_string was written as you gave it."
)
FOLDED_OK = f"File edited successfully\n{NOTE}"
PLAIN = f"ERROR: old_string is not in {PATH}. Read the file: it may have changed since you saw it."
TAIL = (
    "Copy old_string from these lines exactly, without the numbers, and retry. "
    "If this is not the text you meant, Read the file: it may have changed since you saw it."
)


def _edit_tool(text: str):
    runtime = _FakeRuntime(files={PATH: text.encode()})
    backend = SandboxBackend(_make_sandbox(runtime), WORK_DIR)
    _read, _write, edit = create_filesystem_tools(backend)
    return runtime, backend, edit


async def _edit(edit, old: str, new: str, **kw) -> str:
    return await edit.ainvoke({"file_path": PATH, "old_string": old, "new_string": new, **kw})


def _file(runtime: _FakeRuntime) -> str:
    return runtime.files[PATH].decode()


class TestResolveEdit:
    def test_fold_maps_dashes_and_quotes_one_for_one_and_leaves_nbsp(self):
        text = "a–b — −c “q” ‘s’ end"
        assert fold(text) == "a-b - -c \"q\" 's' end"
        assert len(fold(text)) == len(text)

    def test_an_exact_match_wins_over_a_folded_one(self):
        assert resolve_edit("a–b then a-b", "a-b") == Resolution("a-b", 1)

    def test_one_folded_place_resolves_to_the_files_text(self):
        assert resolve_edit("x 2020–2024 y", "2020-2024") == Resolution("2020–2024", 1, folded=True)

    def test_two_folded_places_resolve_to_none(self):
        assert resolve_edit("a–b and a—b", "a-b").occurrences == 0

    def test_an_overlapping_second_folded_place_counts(self):
        # "-–-" folds to "---", which holds "--" at offsets 0 and 1.
        assert resolve_edit("x-–-y", "--").occurrences == 0

    def test_a_file_past_the_search_cap_is_not_folded(self):
        text = "x" * SEARCH_MAX_CHARS + " a–b"
        assert resolve_edit(text, "a-b").occurrences == 0
        assert resolve_edit(text[4:], "a-b").folded

    def test_an_old_string_longer_than_the_file_is_not_folded(self, monkeypatch):
        def no_fold(text):
            raise AssertionError("folded")

        monkeypatch.setattr("harness.core.edit_resolution.fold", no_fold)
        assert resolve_edit("a–b", "a-b" + "x" * 10_000_000) == Resolution("a-b" + "x" * 10_000_000, 0)


class TestFoldedEdit:
    @pytest.mark.asyncio
    async def test_a_hyphen_for_the_files_en_dash_edits_in_one_call(self, monkeypatch):
        runtime, backend, edit = _edit_tool("# Plan\nShip in Q3–Q4 2026.\nDone.\n")
        calls = []
        real = backend.aedit_text

        async def counted(*args, **kw):
            calls.append(args)
            return await real(*args, **kw)

        monkeypatch.setattr(backend, "aedit_text", counted)

        out = await _edit(edit, "Ship in Q3-Q4 2026.", "Ship in Q1–Q2 2027.")

        assert out == FOLDED_OK
        assert _file(runtime) == "# Plan\nShip in Q1–Q2 2027.\nDone.\n"
        assert len(calls) == 1

    @pytest.mark.asyncio
    async def test_straight_quotes_for_the_files_curly_ones_edit(self):
        runtime, _backend, edit = _edit_tool("He said “don’t” twice.\n")

        out = await _edit(edit, 'He said "don\'t" twice.', 'He said "do" once.')

        assert out == FOLDED_OK
        # new_string is written as given, straight quotes and all.
        assert _file(runtime) == 'He said "do" once.\n'

    @pytest.mark.asyncio
    async def test_an_exact_match_elsewhere_is_the_one_edited(self):
        runtime, _backend, edit = _edit_tool("A: a–b\nB: a-b\n")

        out = await _edit(edit, "a-b", "Z")

        assert out == "File edited successfully"
        assert _file(runtime) == "A: a–b\nB: Z\n"

    @pytest.mark.asyncio
    async def test_a_fold_matching_twice_edits_nothing_and_shows_the_closest(self):
        text = "alpha\nrange 1–2\nbeta\nrange 1—2\ngamma\n"
        runtime, _backend, edit = _edit_tool(text)

        out = await _edit(edit, "range 1-2", "range 3-4", replace_all=True)

        assert _file(runtime) == text
        assert out == (
            f"ERROR: old_string is not in {PATH}. Closest text there now, line 2:\n"
            "     2\trange 1–2\n" + TAIL
        )

    @pytest.mark.asyncio
    async def test_replace_all_takes_a_fold_of_one_place(self):
        runtime, _backend, edit = _edit_tool("keep\nrange 1–2\n")

        out = await _edit(edit, "range 1-2", "range 3-4", replace_all=True)

        assert out == FOLDED_OK
        assert _file(runtime) == "keep\nrange 3-4\n"

    @pytest.mark.asyncio
    async def test_a_fold_whose_text_is_new_string_succeeds_unchanged(self):
        # The model's two strings differ; the file already says what it wants.
        runtime, _backend, edit = _edit_tool("Ship in Q3–Q4.\n")

        out = await _edit(edit, "Ship in Q3-Q4.", "Ship in Q3–Q4.")

        assert out == FOLDED_OK
        assert _file(runtime) == "Ship in Q3–Q4.\n"

    @pytest.mark.asyncio
    async def test_a_no_break_space_is_not_folded(self):
        text = "price: 100 USD\n"
        runtime, _backend, edit = _edit_tool(text)

        out = await _edit(edit, "price: 100 USD", "price: 200 USD")

        assert _file(runtime) == text
        assert out.startswith(f"ERROR: old_string is not in {PATH}.")
        assert NOTE not in out


class TestClosestText:
    @pytest.mark.asyncio
    async def test_a_missing_word_shows_the_lines_numbered_as_read_does(self):
        text = "".join(f"filler line {i}\n" for i in range(1, 7)) + (
            "The quarterly revenue grew strongly in every region.\n"
            "Margins held near the five-year average.\n"
            "Guidance was raised for the full year.\n"
            "closing line\n"
        )
        runtime, _backend, edit = _edit_tool(text)

        out = await _edit(
            edit,
            "The quarterly revenue grew in every region.\n"
            "Margins held near the five-year average.\n"
            "Guidance was raised for the year.",
            "x",
        )

        assert _file(runtime) == text
        assert out == (
            f"ERROR: old_string is not in {PATH}. Closest text there now, lines 7-9:\n"
            "     7\tThe quarterly revenue grew strongly in every region.\n"
            "     8\tMargins held near the five-year average.\n"
            "     9\tGuidance was raised for the full year.\n" + TAIL
        )

    @pytest.mark.asyncio
    async def test_nothing_close_gets_the_plain_not_found(self):
        _runtime, _backend, edit = _edit_tool("alpha beta gamma\ndelta epsilon\n")

        assert await _edit(edit, "completely unrelated words here", "x") == PLAIN

    @pytest.mark.asyncio
    async def test_a_file_past_the_search_cap_is_not_searched(self):
        line = "the quick brown fox jumps over the lazy dog\n"
        text = line * (SEARCH_MAX_CHARS // len(line) + 1)
        assert closest_window(text[: SEARCH_MAX_CHARS - 100], "the quick brown fox jumps over a lazy dog")
        _runtime, _backend, edit = _edit_tool(text)

        assert await _edit(edit, "the quick brown fox jumps over a lazy dog", "x") == PLAIN

    @pytest.mark.asyncio
    async def test_an_old_string_past_forty_lines_gets_the_plain_answer(self):
        lines = [f"row {i} holds value {i * 7}" for i in range(100)]
        _runtime, _backend, edit = _edit_tool("\n".join(lines) + "\n")
        old = "\n".join(lines[10:51]).replace("value 77", "value 78")

        assert await _edit(edit, old, "x") == PLAIN
        # Forty lines are shown whole.
        found = closest_window("\n".join(lines) + "\n", "\n".join(lines[10:50]).replace("value 77", "value 78"))
        assert found is not None and found[0] == 11 and len(found[1]) == 40

    @pytest.mark.asyncio
    async def test_a_crlf_file_gets_the_plain_answer_for_lines_read_strips(self):
        text = "alpha\r\nThe quarterly revenue grew strongly.\r\nMargins held.\r\nomega\r\n"
        _runtime, _backend, edit = _edit_tool(text)

        out = await _edit(edit, "The quarterly revenue grew.\nMargins held.", "x")

        assert out == PLAIN

    @pytest.mark.asyncio
    async def test_a_long_one_line_json_gets_the_plain_answer(self):
        text = json.dumps({"items": [{"k": i, "v": "x" * 10} for i in range(9000)]})[:200_000]
        _runtime, _backend, edit = _edit_tool(text)

        started = time.perf_counter()
        out = await _edit(edit, text.replace('"k": 5,', '"k": 55,', 1), "x")

        assert out == PLAIN
        assert time.perf_counter() - started < 1.0

    def test_a_window_past_the_character_cap_is_not_shown(self):
        line = "word " * 500
        text = f"head\n{line}\n{line}\ntail\n"
        old = f"{line}\n{line.replace('word', 'ward', 1)}"
        assert closest_window(text, old) is None
        # The same miss over shorter lines is shown.
        short = "word " * 50
        assert closest_window(f"head\n{short}\n{short}\ntail\n", f"{short}\n{short.replace('word', 'ward', 1)}")

    def test_many_near_identical_csv_rows_answer_fast(self):
        # A target of rows a block of the file repeats throughout, two values
        # swapped: every window ties on the bound.
        text, old = _csv_case(rows=40)
        started = time.perf_counter()
        out = not_found_error(PATH, text, old)
        assert time.perf_counter() - started < 1.0
        assert out.startswith(f"ERROR: old_string is not in {PATH}. Closest text there now, lines ")

    def test_a_large_markdown_table_answers_fast(self):
        text, old = _table_case(old_lines=40)
        started = time.perf_counter()
        out = not_found_error(PATH, text, old)
        assert time.perf_counter() - started < 1.0
        assert "Closest text there now, lines 1001-1040:" in out

        # Past forty lines the answer is plain, at once.
        text, old = _table_case(old_lines=2_200)
        started = time.perf_counter()
        assert not_found_error(PATH, text, old) == PLAIN
        assert time.perf_counter() - started < 1.0

    @pytest.mark.parametrize(
        ("words", "line_sep", "target_sep", "copies"),
        [
            ([chr(0x4E00 + i) for i in range(1_000)], "的", "之", 87),
            ([a + b for a in string.ascii_letters for b in string.ascii_letters][:1_000], "x", "y", 60),
        ],
        ids=["cjk", "ascii"],
    )
    def test_a_match_in_hundreds_of_short_runs_answers_fast(
        self, words, line_sep, target_sep, copies
    ):
        # One long line copied throughout; the target matches it in hundreds
        # of two-word runs, so every longest-match pass is followed by
        # hundreds more over almost the same range, and every window ties.
        triples = [(words[2 * i], words[2 * i + 1]) for i in range(500)]
        line = " ".join(f"{a} {b} {line_sep}" for a, b in triples)
        old = " ".join(
            f"{a} {b} {target_sep}" if i < 400 else f"{target_sep} {b} {a}"
            for i, (a, b) in enumerate(triples)
        )
        text = f"{line}\n" * copies
        assert len(text) <= SEARCH_MAX_CHARS
        started = time.perf_counter()
        closest_window(text, old)
        assert time.perf_counter() - started < 1.0

    @pytest.mark.asyncio
    async def test_multiple_matches_are_still_refused_as_before(self):
        runtime, _backend, edit = _edit_tool("x\nx\n")

        out = await _edit(edit, "x", "y")

        assert out.startswith("ERROR: old_string found multiple times")
        assert _file(runtime) == "x\nx\n"


def _csv_case(rows: int) -> tuple[str, str]:
    rng = random.Random(1)
    block = [
        ",".join(
            [f"2024-{1 + i % 12:02d}-{1 + i % 28:02d}", rng.choice(["AAPL", "MSFT", "NVDA"])]
            + [f"{rng.uniform(10, 500):.2f}" for _ in range(4)]
            + [str(rng.randint(10**5, 10**8)), f"{rng.uniform(-5, 5):.3f}"]
        )
        for i in range(64)
    ]
    lines = block * (223 * 1024 // sum(len(r) + 1 for r in block) + 1)
    window = lines[643 : 643 + rows]
    fields = window[5].split(",")
    fields[2], fields[3] = fields[3], fields[2]
    window[5] = ",".join(fields)
    return "\n".join(lines) + "\n", "\n".join(window)


def _table_case(old_lines: int) -> tuple[str, str]:
    rng = random.Random(2)
    lines = ["| id | name | sector | price | change | volume |", "|---|---|---|---|---|---|"]
    i = 0
    while sum(len(line) + 1 for line in lines) < 160 * 1024:
        lines.append(
            f"| {i} | Company {i % 50} | {rng.choice(['Tech', 'Energy', 'Health'])} | "
            f"{rng.uniform(1, 999):.2f} | {rng.uniform(-9, 9):.2f}% | {rng.randint(1000, 99999)} |"
        )
        i += 1
    window = lines[1000 : 1000 + old_lines]
    window[old_lines // 2] = window[old_lines // 2].replace("|", "¦", 2)
    return "\n".join(lines) + "\n", "\n".join(window)


@pytest.mark.asyncio
async def test_the_sandbox_reports_a_structured_not_found():
    runtime = _FakeRuntime(files={PATH: b"hello\n"})
    sandbox = _make_sandbox(runtime)

    result = await sandbox.aedit_file_text("notes.md", "missing", "x")

    assert result["success"] is False
    assert result["code"] == "not_found"
    assert result["text"] == "hello\n"


@pytest.mark.asyncio
async def test_the_sandbox_marks_a_folded_edit():
    runtime = _FakeRuntime(files={PATH: b"a\xe2\x80\x93b\n"})
    sandbox = _make_sandbox(runtime)

    result = await sandbox.aedit_file_text("notes.md", "a-b", "c")

    assert result == {"success": True, "message": "File edited successfully", "size": 2, "folded": True}
    assert runtime.files[PATH] == b"c\n"
