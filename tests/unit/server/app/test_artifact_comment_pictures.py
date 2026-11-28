"""A picked block's words, and the pictures a Drive comment's boxes travel
with: refused as the body's own validation refuses, so a client reads one
shape of 422, and kept under the names the server gives them."""

from __future__ import annotations

import base64

import pytest
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from src.server.app.artifacts.models import CommentAnchor, CreateCommentRequest
from src.server.database.artifacts.comments import CommentPicture, anchor_pictures

PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 24
WORKSPACE_PICTURE = ".agents/comments/q3-report-p3-20261118-141205.png"


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def _box(**kw) -> dict:
    return {"page": 1, "x": 0.1, "y": 0.1, "w": 0.3, "h": 0.2, **kw}


def _point() -> dict:
    return {"page": 1, "x": 0.5, "y": 0.5, "w": 0, "h": 0}


def _request(boxes: list[dict] | None = None, pictures=None, anchor=None) -> CreateCommentRequest:
    return CreateCommentRequest(
        anchor=anchor or {"kind": "region", "boxes": boxes or [_box()]},
        body="why here?",
        pictures=pictures,
    )


def _refused(request: CreateCommentRequest, kind: str = "drive") -> dict:
    with pytest.raises(RequestValidationError) as e:
        request.check_against(kind)
    (error,) = e.value.errors()
    assert error["type"] == "value_error"
    return error


# --- the words inside a box ---------------------------------------------------


def test_a_box_keeps_its_words():
    anchor = {"kind": "region", "boxes": [_box(quote="Revenue rose 12%."), _box(page=2)]}
    assert CommentAnchor.model_validate(anchor).model_dump(exclude_none=True) == anchor


@pytest.mark.parametrize(
    "box",
    [
        # A point covers no words.
        {**_point(), "quote": "Revenue"},
        _box(quote="x" * 2001),
        _box(quote=7),
    ],
)
def test_words_a_box_cannot_hold_are_refused(box):
    with pytest.raises(ValidationError):
        CommentAnchor.model_validate({"kind": "region", "boxes": [box]})


def test_half_a_surrogate_pair_in_a_boxs_words_is_made_whole():
    anchor = CommentAnchor.model_validate(
        {"kind": "region", "boxes": [_box(quote="margin \ud83d")]}
    )
    assert anchor.boxes[0].quote == "margin �"


# --- pictures -----------------------------------------------------------------


def test_a_drive_comment_keeps_each_picture_under_its_boxs_name():
    request = _request(
        [_box(quote="Revenue"), _point(), _box(page=2)],
        pictures=[{"box": 2, "data": _b64(JPEG)}, {"box": 0, "data": _b64(PNG)}],
    )
    request.check_against("drive")
    anchor, pictures = request.stored()

    assert [b.get("picture") for b in anchor["boxes"]] == ["box-1.png", None, "box-3.jpg"]
    assert anchor["boxes"][0]["quote"] == "Revenue"
    assert pictures == (
        CommentPicture("box-3.jpg", "image/jpeg", JPEG),
        CommentPicture("box-1.png", "image/png", PNG),
    )
    # The stored anchor reads back through the same model a response uses.
    assert CommentAnchor.model_validate(anchor).boxes[0].picture == "box-1.png"
    # And names nothing in a workspace folder for the cleanup to remove.
    assert anchor_pictures(anchor) == []


def test_a_comment_without_pictures_is_stored_as_sent():
    request = _request([_box(quote="Revenue")])
    request.check_against("drive")
    assert request.stored() == (
        {"kind": "region", "boxes": [_box(quote="Revenue")]},
        (),
    )


@pytest.mark.parametrize(
    ("kind", "pictures", "boxes", "anchor", "loc", "reason"),
    [
        (
            "file", [{"box": 0, "data": _b64(PNG)}], None, None,
            ("body", "pictures"), "only a Drive file's comment has pictures",
        ),
        (
            "chart", [{"box": 0, "data": _b64(PNG)}], None,
            {"kind": "chart", "marks": [
                {"type": "point", "time": "2026-10-01", "price": 100.0},
            ]},
            ("body", "pictures"), "only a Drive file's comment has pictures",
        ),
        (
            "drive", [{"box": 0, "data": _b64(PNG)}], None,
            {"kind": "block", "lines": "1", "quote": "Ship it"},
            ("body", "pictures"), "pictures go with a region's boxes",
        ),
        (
            "drive", [{"box": 1, "data": _b64(PNG)}], [_box()], None,
            ("body", "pictures", 0, "box"), "a picture names one of the anchor's boxes",
        ),
        (
            "drive", [{"box": 0, "data": _b64(PNG)}, {"box": 0, "data": _b64(JPEG)}],
            [_box()], None,
            ("body", "pictures", 1, "box"), "a box has one picture",
        ),
        (
            "drive", [{"box": 1, "data": _b64(PNG)}], [_box(), _point()], None,
            ("body", "pictures", 0, "box"), "a point has no picture",
        ),
    ],
)
def test_pictures_a_comment_cannot_keep_are_refused(kind, pictures, boxes, anchor, loc, reason):
    error = _refused(_request(boxes, pictures=pictures, anchor=anchor), kind)
    assert (error["loc"], error["msg"]) == (loc, f"Value error, {reason}")


def test_pictures_past_8_mib_together_are_refused():
    big = PNG + b"\x00" * (1024 * 1024 - len(PNG))
    boxes = [_box(x=0.01 * i) for i in range(9)]
    pictures = [{"box": i, "data": _b64(big)} for i in range(8)]
    # Eight of them are 8 MiB, which is allowed; one small one more is not.
    _request(boxes[:8], pictures=pictures).check_against("drive")
    error = _refused(_request(boxes, pictures=[*pictures, {"box": 8, "data": _b64(PNG)}]))
    assert (error["loc"], error["msg"]) == (
        ("body", "pictures"),
        "Value error, the pictures are at most 8 MiB together",
    )


def test_pictures_past_the_bound_are_refused_before_one_is_read():
    """Each is within its own bound, so only the sum can refuse them, and it
    does before any is decoded: none of these is base64, which nothing reads
    far enough to say."""
    boxes = [_box(x=0.01 * i) for i in range(11)]
    pictures = [{"box": i, "data": "!" * (1024 * 1024)} for i in range(11)]
    with pytest.raises(ValidationError) as e:
        _request(boxes, pictures=pictures)
    (error,) = e.value.errors()
    assert error["msg"] == "Value error, the pictures are at most 8 MiB together"


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (_b64(b"GIF89a" + b"\x00" * 20), "a picture is a PNG or a JPEG"),
        (_b64(b"<svg/>"), "a picture is a PNG or a JPEG"),
        ("not base64!", "a picture is base64"),
        ("data:image/png;base64," + _b64(PNG), "a picture is base64"),
        (_b64(PNG + b"\x00" * (1024 * 1024)), "a picture is at most 1 MiB"),
    ],
)
def test_a_picture_that_is_not_a_small_png_or_jpeg_is_refused(data, reason):
    with pytest.raises(ValidationError) as e:
        _request(pictures=[{"box": 0, "data": data}])
    (error,) = e.value.errors()
    assert (error["loc"], error["msg"]) == (("pictures", 0, "data"), f"Value error, {reason}")


@pytest.mark.parametrize(
    "pictures",
    [
        [{"box": -1, "data": _b64(PNG)}],
        [{"box": 0, "data": _b64(PNG), "name": "box-1.png"}],
        [{"box": i, "data": _b64(PNG)} for i in range(65)],
    ],
)
def test_a_picture_list_out_of_shape_is_refused(pictures):
    with pytest.raises(ValidationError):
        _request(pictures=pictures)


def test_exactly_1_mib_is_allowed():
    data = PNG + b"\x00" * (1024 * 1024 - len(PNG))
    _request(pictures=[{"box": 0, "data": _b64(data)}]).check_against("drive")


@pytest.mark.parametrize("picture", [WORKSPACE_PICTURE, "box-1.png"])
def test_a_box_on_a_drive_file_names_no_picture_of_its_own(picture):
    error = _refused(_request([_box(picture=picture)]))
    assert (error["loc"], error["msg"]) == (
        ("body", "anchor", "boxes", 0, "picture"),
        "Value error, a box on a Drive file has no picture",
    )


def test_a_box_on_a_workspace_file_names_only_a_workspace_picture():
    _request([_box(picture=WORKSPACE_PICTURE)]).check_against("file")
    error = _refused(_request([_box(picture="box-1.png")]), "file")
    assert (error["loc"], error["msg"]) == (
        ("body", "anchor", "boxes", 0, "picture"),
        "Value error, a box's picture is in the workspace's comments folder",
    )


@pytest.mark.parametrize("picture", ["box-0.png", "box-1.gif", "box-100.png", "x/box-1.png"])
def test_a_drive_picture_name_the_server_never_gives_is_refused(picture):
    with pytest.raises(ValidationError):
        CommentAnchor.model_validate({"kind": "region", "boxes": [_box(picture=picture)]})
