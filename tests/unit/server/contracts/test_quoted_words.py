"""Selected words are kept as a quote only when they are in the post
(``contracts.quoted_words``): a bot's post is markdown, the browser
sends what the reader saw rendered."""

from __future__ import annotations

import pytest

from src.server.contracts.quoted_words import fold, words_in

BOT_POST = """## Memory view

**DRAM** contract prices rise again; see [TrendForce](https://example.com/a_(b)) and
![chart](https://example.com/c.png) the [Q1 note][q1].

1. HBM is *still* sold out
2. Capex goes `up`, not down
- [x] checked with Micron

| Maker | 2027 capex |
|---|---|
| SK hynix | significantly higher |

```python
capex = 52
```

[q1]: https://example.com/q1
"""


@pytest.mark.parametrize(
    "selected",
    [
        "DRAM contract prices rise again; see TrendForce and",  # bold, a link
        "see TrendForce and the Q1 note",  # a picture dropped, a reference link
        "HBM is still sold out\nCapex goes up, not down",  # list numbers, emphasis, code
        "sold out Capex goes up",
        "not down checked with Micron",  # a task's box
        "Maker\t2027 capex\nSK hynix\tsignificantly higher",  # a table as the browser copies it
        "significantly higher\ncapex = 52",  # a code fence's line dropped
        "  dram CONTRACT Prices  ",  # case and spaces
    ],
)
def test_rendered_words_are_found_in_their_markdown(selected):
    assert words_in(selected, BOT_POST)


@pytest.mark.parametrize(
    "selected",
    [
        "Capex goes down",  # words not there
        "example.com",  # a link's target the reader never saw
        "chart",  # a picture's text
        "python",  # a fence's language
        "q1 https",  # a reference definition
        "HBM is sold out",  # a word dropped from the middle
    ],
)
def test_words_not_in_the_post_are_not_found(selected):
    assert not words_in(selected, BOT_POST)


@pytest.mark.parametrize("selected", ["", "   ", " -- ; ", "，。", "**", "...!?"])
def test_a_selection_empty_after_folding_is_in_nothing(selected):
    assert fold(selected) == ""
    assert not words_in(selected, BOT_POST)
    assert not words_in(selected, "")


def test_cjk_is_compared_letter_by_letter_without_its_punctuation():
    post = "**台积电**今年资本支出约 520 亿美元，高于预期。ＨＢＭ仍然售罄。"
    assert words_in("资本支出约520亿美元，高于预期", post)
    assert words_in("台积电今年", post)
    assert not words_in("资本支出约 600 亿美元", post)
    assert fold("ＨＢＭ") == "ｈｂｍ"


def test_entities_compare_as_the_reader_saw_them():
    assert words_in("R&D spend", "R&amp;D spend rose")


@pytest.mark.parametrize(
    ("selected", "post"),
    [
        ("$10.00", "It costs $1,000 today"),  # a point is not a comma
        ("grew 5%", "It grew -5% last year"),  # a figure's sign is its own
        ("1020", "between 10-20 units"),  # a range is not one figure
        ("10/2", "on 1/02 we met"),  # a date's slash stays where it was written
    ],
)
def test_a_figure_keeps_its_marks_so_another_figure_does_not_pass_for_it(selected, post):
    """A quote is stored in its sender's spelling under the writer's name:
    with a figure's marks folded away, words the writer never wrote would
    pass for theirs."""
    assert not words_in(selected, post)


@pytest.mark.parametrize(
    ("selected", "post"),
    [
        ("$1,000", "It costs **$1,000** today"),
        ("grew -5%", "It grew -5% last year"),
        ("about 1.5x", "about 1\\.5x"),  # markdown's escape is not what the reader saw
        ("covid 19", "covid-19 cases"),  # a hyphen after a letter is no figure's mark
        ("Step two", "1. Step one\n2. Step two"),  # an ordered list's numbers still drop
        ("item 5", "- item\n- 5"),  # a list's dash before a space is no sign
    ],
)
def test_what_a_reader_saw_of_a_figure_is_still_found(selected, post):
    assert words_in(selected, post)


@pytest.mark.parametrize(
    ("selected", "post", "found"),
    [
        ("Profit was $500", "Profit was -$500", False),  # the sign across its currency
        ("Profit was -$500", "Profit was -$500", True),
        ("Margin was 5%", "Margin was .5%", False),  # a point that opens the figure
        ("Margin was .5%", "Margin was .5%", True),
        ("see fig", "see fig. 5", True),  # a sentence's point before a figure is no part of it
        ("v1.2.3 ships", "v1.2.3 ships now", True),
    ],
)
def test_a_figures_sign_and_opening_point_are_its_own(selected, post, found):
    """A loss is not a profit, nor half a percent five: the sign keeps across
    a currency symbol, and a point opening a figure is kept."""
    assert words_in(selected, post) is found
