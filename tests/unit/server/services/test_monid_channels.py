"""The channel cards: every shipped channel is run, its card is the record
contract the agent reads, and its inputs are held to what the card lists."""

from __future__ import annotations

import json
import re

import pytest

from src.server.services.monid.channels import (
    _FRONT,
    CHANNELS_DIR,
    WIRING_DIR,
    CardError,
    channels,
    parse_card,
)

_WIRING = "provider: p\nendpoint: /e\nmax_cost_usd: 0.01\n"


def _card(front: str = "", stem: str = "a.b") -> str:
    return f"---\nchannel: {stem}\nfields: [id]\n{front}---\nbody\n"


def _line(text: str, label: str) -> str | None:
    """The JSON after ``label:``, on the same line or the next."""
    match = re.search(rf"^{label}:[ \t]*(\S.*)?\n(.*)$", text, re.MULTILINE)
    if not match:
        return None
    return (match.group(1) or match.group(2)).strip()


def test_every_shipped_channel_is_run() -> None:
    # A channel that fails to parse is logged and skipped at runtime, which
    # would quietly take it away from the agent and the allowlist.
    cards = sorted(p.stem for p in CHANNELS_DIR.glob("*.md"))
    assert cards, "no channel cards shipped"
    assert sorted(p.stem for p in WIRING_DIR.glob("*.yaml")) == cards
    assert sorted(channels()) == cards
    for card in channels().values():
        assert card.summary, f"{card.id} has no summary line to grep"


@pytest.mark.parametrize("stem", sorted(p.stem for p in CHANNELS_DIR.glob("*.md")))
def test_a_cards_example_and_sample_match_its_contract(stem: str) -> None:
    text = (CHANNELS_DIR / f"{stem}.md").read_text(encoding="utf-8")
    card = channels()[stem]
    body = text[_FRONT.match(text).end() :]

    sample = _line(body, "Sample")
    assert sample, f"{stem}: no Sample: line"
    # The sample is one record as the adapter returns it.
    assert list(json.loads(sample)) == list(card.fields), (
        f"{stem}: Sample keys are not the card's fields"
    )

    example = _line(body, "Inputs")
    assert example, f"{stem}: no Inputs: line"
    card.monid_input(json.loads(example))


def test_inputs_are_split_by_place_with_the_fixed_ones_laid_over() -> None:
    card = parse_card(
        _card(
            "inputs:\n"
            "  q: {type: string, required: true}\n"
            "  limit: {type: integer, maximum: 20}\n"
            "  hash: {type: string}\n"
        ),
        stem="a.b",
        wiring=_WIRING + "fixed:\n  body: {max_cost_usd: 0.0005}\n"
        "places: {limit: query, hash: path}\n",
    )

    assert card.monid_input({"q": "NVDA", "limit": 5, "hash": "0x1"}) == {
        "body": {"q": "NVDA", "max_cost_usd": 0.0005},
        "queryParams": {"limit": 5},
        "pathParams": {"hash": "0x1"},
    }


def test_a_null_optional_input_is_dropped() -> None:
    card = parse_card(
        _card(
            "inputs:\n  q: {type: string, required: true}\n  limit: {type: integer}\n"
        ),
        stem="a.b",
        wiring=_WIRING,
    )

    out = card.monid_input({"q": "x", "limit": None})

    assert "limit" not in json.dumps(out)


def test_an_integer_for_a_string_input_is_sent_as_its_digits() -> None:
    card = parse_card(
        _card("inputs:\n  product_id: {type: string, required: true}\n"),
        stem="a.b",
        wiring=_WIRING,
    )

    out = card.monid_input({"product_id": 938003185})

    assert "938003185" in json.dumps(out)
    assert 938003185 not in [v for place in out.values() for v in place.values()]


@pytest.mark.parametrize(
    ("values", "needle"),
    [
        ({}, "needs q"),
        ({"q": None}, "needs q"),
        ({"q": "x", "route": "fast"}, "takes no input route"),
        ({"q": 3.5}, "q must be a string"),
        ({"q": True}, "q must be a string"),
        ({"q": "x", "limit": 50}, "at most 20"),
        ({"q": "x", "limit": True}, "limit must be a integer"),
        ({"q": "x", "sort": "top"}, "must be one of new, hot"),
    ],
)
def test_inputs_the_card_does_not_allow_are_refused(values: dict, needle: str) -> None:
    card = parse_card(
        _card(
            "inputs:\n"
            "  q: {type: string, required: true}\n"
            "  limit: {type: integer, maximum: 20}\n"
            "  sort: {type: string, enum: [new, hot]}\n"
        ),
        stem="a.b",
        wiring=_WIRING,
    )

    with pytest.raises(CardError, match=needle):
        card.monid_input(values)


@pytest.mark.parametrize(
    ("front", "wiring", "needle"),
    [
        # Provider wiring stays off the card, so the agent reads one record shape.
        ("records: data\n", "", "the card cannot set records"),
        ("inputs:\n  q: {in: query}\n", "", "input q cannot set in"),
        ("", "summary: x\n", "the wiring cannot set summary"),
        ("inputs:\n  q: {type: string}\n", "fixed:\n  body: {q: 1}\n", "both fixed"),
        ("inputs:\n  q: {type: string, maximum: 3}\n", "", "has maximum but"),
        ("inputs:\n  q: {}\n", "places: {q: header}\n", "not body, query or path"),
        ("", "places: {q: query}\n", "places names q"),
        ("", "from: {title: a.title}\n", "from names title"),
        ("", "drop: [author]\n", "must go inside a field"),
        ("", "drop: id.author\n", "drop lists dotted paths"),
        ("inputs: [q]\n", "", "inputs maps each input"),
        ("", "fixed: [q]\n", "fixed takes body, query or path"),
        ("inputs:\n  q: {type: [string]}\n", "", "has type"),
        ("inputs:\n  q: {enum: new}\n", "", "enum that is not a list"),
        ("inputs:\n  q: {}\n", "places: {q: [query]}\n", "not body, query or path"),
    ],
)
def test_a_channel_that_cannot_be_run_as_written_is_refused(
    front: str, wiring: str, needle: str
) -> None:
    with pytest.raises(CardError, match=needle):
        parse_card(_card(front), stem="a.b", wiring=_WIRING + wiring)


@pytest.mark.parametrize(
    "fields", ["fields: []\n", "fields: [id, id]\n", "fields: [note.id]\n"]
)
def test_fields_must_name_each_key_once(fields: str) -> None:
    text = _card().replace("fields: [id]\n", fields)
    with pytest.raises(CardError, match="fields must list"):
        parse_card(text, stem="a.b", wiring=_WIRING)


def test_the_id_must_be_the_file_name() -> None:
    with pytest.raises(CardError, match="channel must be the file name"):
        parse_card(_card(stem="other.id"), stem="a.b", wiring=_WIRING)


def test_a_price_cap_must_be_a_price() -> None:
    with pytest.raises(CardError, match="max_cost_usd"):
        parse_card(_card(), stem="a.b", wiring=_WIRING.replace("0.01", "5"))


def test_a_bad_card_leaves_the_others_running(tmp_path) -> None:
    cards, wiring = tmp_path / "channels", tmp_path / "wiring"
    cards.mkdir()
    wiring.mkdir()
    (cards / "a.good.md").write_text(_card(stem="a.good"))
    (wiring / "a.good.yaml").write_text(_WIRING)
    (cards / "a.bad.md").write_text(_card("inputs: [q]\n", stem="a.bad"))
    (wiring / "a.bad.yaml").write_text(_WIRING)
    (cards / "a.binary.md").write_bytes(b"\xff\xfe")
    (wiring / "a.binary.yaml").write_text(_WIRING)

    assert sorted(channels(cards, wiring)) == ["a.good"]
