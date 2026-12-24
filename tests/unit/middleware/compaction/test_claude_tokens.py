"""Keep calibration local to the text it was measured on, using an offline encoder."""

from types import SimpleNamespace

import pytest
from langchain_core.messages import HumanMessage, ToolMessage

from harness.agent.middleware.compaction import claude_tokens, utils


@pytest.fixture
def encoder(monkeypatch):
    def encode(text, *, disallowed_special):
        assert disallowed_special == ()
        # Two pieces for a fragmented Han character, one for everything else.
        return [0] * (len(text) + text.count("體"))

    enc = SimpleNamespace(encode=encode)
    monkeypatch.setattr(utils, "_get_tiktoken_encoder", lambda: enc)
    return enc


@pytest.mark.parametrize(
    "row",
    [
        "ABC,12,3.45",
        "ABC\t-1.2e3\t5",
        "ABC   15   2.6%",
        "| ABC | 13 | 14 |",
        '{"symbol":"ABC","price":12,"volume":123}',
        '{"symbol":"ABC","price":"12","volume":"123"}',
        '{ "price" : -2.5e3, "volume" : "123" }',
    ],
)
def test_table_stays_between_its_surrounding_paragraphs(row, encoder):
    prefix = "Price,change,volume\r\n"
    table = (row + "\r\n") * 3
    suffix = "Prices at close. <|endoftext|>"
    text = prefix + table + suffix
    assert list(claude_tokens._blocks(text)) == [(prefix, False), (table, True), (suffix, False)]
    base = claude_tokens._estimate(encoder, table, False)
    adjusted = claude_tokens._estimate(encoder, table, True)
    assert adjusted != base
    assert 0.85 * base <= adjusted <= 1.15 * base
    expected = sum(claude_tokens._estimate(encoder, t, False) for t in (prefix, suffix)) + adjusted
    assert utils.count_tokens_claude([ToolMessage(text, tool_call_id="t")]) == round(expected) + 3


def test_runs_end_at_changes_in_width_and_at_end_of_input():
    one = "A,1,2\n" * 3
    two = ("B,1,2,3\n" * 3).rstrip()
    assert list(claude_tokens._blocks(one + two)) == [(one, True), (two, True)]


@pytest.mark.parametrize(
    "text",
    [
        "I bought 2, then 3, then 4.\n" * 5,
        "A,1,2\nB,3,4\nNotes\nC,5,6",
        "| exact (25 fields) | 100.0 [99, 100] n=690 | +0.15 |\n" * 5,
        "a,1,2\na,1,2,3\na,1,2",
        '{"status":"Event at 10:30:45 UTC","desc":"ok"}\n' * 3,
        '{"time":"12:30:00","active":true,"count":3}\n' * 3,
        '{"start":"2026-12-12","end":"2026-12-14"}\n' * 3,
        '{"id":"42kg","asset":"2 units"}\n' * 3,
        '{"price":1,"volume":2,}\n' * 3,
        "標題\n\n2026 年收入增加 12%，成本增加 7%。",
    ],
)
def test_prose_and_isolated_numbers_keep_one_estimate(text):
    assert list(claude_tokens._blocks(text)) == [(text, False)]


def test_script_adjustment_is_bounded_and_does_not_boost_hangul(encoder):
    def count(s):
        return utils.count_tokens_claude([HumanMessage(s * 100)]) - 3

    assert count("한") == 99
    assert count("中") == 99
    assert count("體") == round(0.90 * 198)
    assert count("か") == round(0.90 * 99)
