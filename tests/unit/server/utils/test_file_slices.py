"""The ``slices`` parameter: what it asks for, and when it is left alone so the
``Range`` beside it is answered as if it were not there."""

from __future__ import annotations

import pytest

from src.server.utils.file_slices import (
    SLICES_MAX,
    RANGE_MAX_BYTES,
    requested_slices,
    slices_response,
)
from tests.unit.server.utils.byteranges import slices_of


def test_every_slice_is_read_in_the_order_asked() -> None:
    assert requested_slices("500-599,0-99,7-7", (500, 599)) == [(500, 599), (0, 99), (7, 7)]


@pytest.mark.parametrize(
    ("slices", "first_range"),
    [
        (None, (0, 99)),
        ("", (0, 99)),
        # One slice is what the Range already says.
        ("0-99", (0, 99)),
        # The Range names other bytes, or none.
        ("0-99,200-299", (0, 98)),
        ("0-99,200-299", None),
        ("0-99,299-200", (0, 99)),
        ("0-99,-500", (0, 99)),
        ("0-99,200-", (0, 99)),
        ("0-99, 200-299", (0, 99)),
        ("0-99,200-299,", (0, 99)),
        # Digits to Python's int(), not to the shell.
        ("0-99,\u0661-\u0662", (0, 99)),
        ("0-99,0-" + "9" * 19, (0, 99)),
        (",".join(["0-0"] * (SLICES_MAX + 1)), (0, 0)),
        (f"0-99,100-{RANGE_MAX_BYTES}", (0, 99)),
    ],
)
def test_anything_else_is_left_to_the_range(slices, first_range) -> None:
    assert requested_slices(slices, first_range) is None


def test_the_limits_themselves_are_taken() -> None:
    assert len(requested_slices(",".join(["0-0"] * SLICES_MAX), (0, 0)) or ()) == SLICES_MAX
    assert requested_slices(f"0-99,100-{RANGE_MAX_BYTES - 1}", (0, 99)) is not None


def test_an_answer_carries_each_slice_with_where_it_sits() -> None:
    response = slices_response(
        [(4, b"\r\n--"), (0, b"ab")], size=10, mime="application/pdf", headers={"ETag": '"v1"'}
    )
    assert response.headers["etag"] == '"v1"'
    assert slices_of(response) == [("bytes 4-7/10", b"\r\n--"), ("bytes 0-1/10", b"ab")]
