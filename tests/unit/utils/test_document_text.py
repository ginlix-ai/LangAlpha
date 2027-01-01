"""The PDF reader over real files. The child around it is tested with the Drive's."""

from __future__ import annotations

import os
import socket
import sys

import pytest

from src.utils.document_text import child
from tests.unit.utils.pdf_files import text_pdf


def _page(*draws: tuple[float, float, str], rotate: int = 0) -> str:
    # Not through the fork: these files embed no font, and macOS kills a fork of
    # a process with threads, as pytest is, when it loads one of the system's.
    text = child._pdfium_read(text_pdf(list(draws), rotate=rotate), 1 << 20)
    return text.removeprefix("--- Page 1 ---\n\n")


def test_pages_are_marked_and_blank_ones_left_out():
    text = child._pdfium_read(text_pdf("First", " ", "Third"), 1 << 20)
    assert text == "--- Page 1 ---\n\nFirst\n\n--- Page 3 ---\n\nThird"


@pytest.mark.parametrize("rotate", [0, 90, 180, 270])
def test_words_apart_on_the_page_are_apart_in_the_text(rotate):
    """Report software draws each word on its own, with no space between."""
    assert _page((72, 500, "Net"), (89.4, 500, "income"), rotate=rotate) == "Net income"


def test_kerned_letters_stay_one_word():
    assert _page((72, 700, "A"), (78.9, 700, "V"), (85.7, 700, "E")) == "AVE"


def _tracked(x: float, text: str, apart: float) -> list[tuple[float, float, str]]:
    return [(x + i * apart, 700, letter) for i, letter in enumerate(text) if letter != " "]


def test_a_heading_with_its_letters_set_apart_keeps_its_words():
    """Each letter on its own, 2 points from the next, and no spaces."""
    assert _page(*_tracked(72, "HUNCH HUNDR", 9.0)) == "HUNCH HUNDR"


@pytest.mark.parametrize("apart", [8.8, 12.0])
def test_figures_in_columns_of_one_digit_stay_apart(apart):
    assert _page(*_tracked(72, "1234567", apart)) == "1 2 3 4 5 6 7"


def test_a_row_of_dots_does_not_join_the_words_before_it():
    dots = _tracked(150, "." * 30, 5.0)
    assert _page((72, 700, "Net"), (89.4, 700, "income"), *dots, (310, 700, "12")).startswith(
        "Net income"
    )


def test_a_table_drawn_a_column_at_a_time_reads_by_row():
    assert _page(
        (72, 700, "Revenue"), (72, 686, "Net income"),
        (300, 700, "1,204"), (300, 686, "\\(310\\)"),
        (400, 700, "1,101"), (400, 686, "87"),
    ) == "Revenue 1,204 1,101\nNet income (310) 87"  # fmt: skip


def test_a_second_column_of_prose_is_left_where_it_is_drawn():
    assert _page(
        (72, 700, "Left one"), (72, 686, "Left two"), (320, 700, "Right one")
    ) == "Left one\nLeft two\nRight one"  # fmt: skip


def test_a_damaged_file_is_still_read():
    """Its table of objects points nowhere."""
    data = text_pdf("x" * 60).replace(b"startxref\n", b"startxref\n9")
    assert "x" * 60 in child.pdf_text(data, 1 << 20)


@pytest.mark.skipif(sys.platform != "linux", reason="no such filter elsewhere")
@pytest.mark.parametrize(
    "act",
    [
        lambda: open(f"/proc/{os.getppid()}/environ").read(),
        lambda: open(os.devnull, "w"),
        socket.socket,
        os.fork,
        lambda: os.kill(os.getppid(), 0),
        lambda: os.execv(sys.executable, ["python", "-V"]),
        lambda: os.write(1, b"ok 0\n"),
    ],
    ids=["read a file", "write a file", "network", "fork", "signal", "run a program", "answer"],
)
def test_a_pdf_that_took_over_pdfium_could_reach_nothing(act):
    with pytest.raises(RuntimeError, match="PermissionError|Bad file descriptor"):
        child._apart(lambda content, cap: act() and "", b"", 1)


def test_a_pdf_that_kills_pdfium_is_read_by_the_other_reader(monkeypatch):
    monkeypatch.setattr(child, "_pdfium_read", lambda content, cap: os.abort())
    assert "x" * 60 in child.pdf_text(text_pdf("x" * 60), 1 << 20)


def test_running_out_of_room_in_the_fork_is_too_large(monkeypatch):
    def full(content, cap):
        raise MemoryError

    monkeypatch.setattr(child, "_pdfium_read", full)
    with pytest.raises(child.TooLarge):
        child.pdf_text(text_pdf("x" * 60), 1 << 20)
