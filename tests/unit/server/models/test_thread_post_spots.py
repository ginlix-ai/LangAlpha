"""A message on a place in a file, as the app sends and reads it
(``models/thread_post.py``): what a send may say of a spot, the anchor it
keeps, and the spot a post reads with."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.server.models.thread_post import ANCHOR_MAX_BYTES, ThreadPostIn, thread_post

MESSAGE = "44444444-4444-4444-8444-444444444444"
FILE = "66666666-6666-4666-8666-666666666666"
TEXT_ANCHOR = {"kind": "text", "quote": "capex up 12%", "label": "Guidance"}
REGION = {
    "kind": "region",
    "boxes": [{"x": 0.1, "y": 0.2, "w": 0.3, "h": 0.1, "page": 2, "quote": "Fab 21",
               "picture": "box-1.png"}],
}


def _in(**fields) -> ThreadPostIn:
    return ThreadPostIn.model_validate({"text": "look here", **fields})


def test_a_spot_keeps_its_anchor_as_a_file_comment_keeps_one():
    body = _in(spot={"file_id": FILE, "anchor": TEXT_ANCHOR})
    assert body.spot is not None and body.spot.anchor == TEXT_ANCHOR


def test_a_boxs_picture_stays_with_file_comments():
    body = _in(spot={"file_id": FILE, "anchor": REGION})
    (box,) = body.spot.anchor["boxes"]
    assert "picture" not in box and box["quote"] == "Fab 21"


@pytest.mark.parametrize(
    "fields, words",
    [
        ({"parent_id": MESSAGE, "spot": {"file_id": FILE, "anchor": TEXT_ANCHOR}},
         "takes a message of its own, not a comment"),
        ({"spot": {"file_id": FILE, "anchor": TEXT_ANCHOR},
          "workspace_file": {"path": "deck.pdf"}}, "Send spot or workspace_file, not both"),
        ({"spot_post_id": MESSAGE}, "Extra inputs are not permitted"),
        ({"parent_id": MESSAGE, "workspace_file": {"path": "deck.pdf"}}, "a message of its own"),
        ({"workspace_file": {"path": "deck.pdf"}, "attachment_ids": [f"{n}6666666-6666-4666-8666-666666666666" for n in range(10)]},
         "at most 10 files"),
        ({"spot": {"file_id": FILE, "anchor": {"kind": "chart",
          "marks": [{"kind": "point", "x": 1, "y": 2}]}}}, "not a chart"),
        ({"spot": {"file_id": FILE, "anchor": {"kind": "text",
          "nope": 1}}}, "anchor nope"),
        ({"spot": {"file_id": FILE}}, "Field required"),
        ({"spot": {"anchor": TEXT_ANCHOR}}, "Field required"),
    ],
)
def test_a_send_that_says_too_much_or_too_little_of_a_spot_is_refused(fields, words):
    with pytest.raises(ValidationError) as e:
        _in(**fields)
    assert words in str(e.value)


def test_an_anchor_past_its_cap_is_refused(monkeypatch):
    import src.server.models.thread_post as model

    monkeypatch.setattr(model, "ANCHOR_MAX_BYTES", 40)
    with pytest.raises(ValidationError, match="an anchor holds at most 40 bytes"):
        _in(spot={"file_id": FILE, "anchor": TEXT_ANCHOR})
    assert ANCHOR_MAX_BYTES == 65536


def test_a_workspace_file_alone_is_something_to_post():
    body = ThreadPostIn.model_validate({"workspace_file": {"path": "results/deck.pdf"}})
    assert body.text == "" and body.workspace_file.anchor is None
    placed = ThreadPostIn.model_validate(
        {"workspace_file": {"path": "results/deck.pdf", "anchor": TEXT_ANCHOR}}
    )
    assert placed.workspace_file.anchor == TEXT_ANCHOR


def _row(**overrides) -> dict:
    row = {
        "post_id": "77777777-7777-4777-8777-777777777777", "post_seq": 14, "number": 9,
        "thread_id": "11111111-1111-4111-8111-111111111111", "parent_id": MESSAGE,
        "author_kind": "member", "user_id": "u-bo", "user_name": "Bo",
        "text": "this number?", "created_at": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


ROOT = "77777777-7777-4777-8777-777777777777"
ON_COMMENT = "99999999-9999-4999-8999-999999999999"


def test_the_message_that_opened_a_spot_reads_with_its_anchor_and_file():
    post = thread_post(_row(
        parent_id=None, spot_root_id=ROOT, spot_opens=True, spot_anchor=TEXT_ANCHOR,
        spot_file_id=FILE, spot_file_name="deck.pdf", spot_file_mime_type="application/pdf",
        spot_file_size=12, spot_file_workspace_path=None,
        spot_on_post_id=MESSAGE, spot_on_parent_id=None,
        spot_on_created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        spot_on_author_kind="member", spot_on_user_id="u-al", spot_on_user_name="Al",
    ))
    spot = post.spot
    assert spot is not None
    assert (spot.root_post_id, spot.label, spot.quote, spot.anchor) == (
        ROOT, "Guidance", "capex up 12%", TEXT_ANCHOR
    )
    assert spot.file.name == "deck.pdf" and spot.file.size == 12
    assert (spot.file_on.post_id, spot.file_on.parent_id, spot.file_on.author.name) == (
        MESSAGE, None, "Al"
    )


def test_the_file_of_a_spot_may_be_on_a_comment():
    post = thread_post(_row(
        parent_id=None, spot_root_id=ROOT, spot_opens=True, spot_anchor=TEXT_ANCHOR,
        spot_file_id=FILE, spot_file_name="deck.pdf", spot_file_mime_type="application/pdf",
        spot_file_size=12, spot_on_post_id=ON_COMMENT, spot_on_parent_id=MESSAGE,
        spot_on_created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        spot_on_author_kind="bot", spot_on_user_id="u-al", spot_on_user_name="Al",
        spot_on_bot_id="b1", spot_on_bot_name="Ada", spot_on_bot_handle="ada",
    ))
    assert post.spot.file_on.post_id == ON_COMMENT
    assert post.spot.file_on.parent_id == MESSAGE
    assert post.spot.file_on.author.kind == "bot"


def test_a_comment_under_a_spot_message_names_the_spot_without_the_anchor():
    post = thread_post(_row(
        spot_root_id=MESSAGE, spot_opens=False, spot_anchor=TEXT_ANCHOR,
        spot_file_id=None, spot_file_name=None,
    ))
    assert post.spot.root_post_id == MESSAGE
    assert (post.spot.anchor, post.spot.file, post.spot.quote) == (None, None, "capex up 12%")
    assert post.spot.file_on is None


def test_a_post_in_no_spot_reads_with_none():
    assert thread_post(_row()).spot is None
