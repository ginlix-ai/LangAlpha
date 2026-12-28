"""The code ranges priced apart from their venue, as the web's table has them.

The web infers a currency from a bare ticker with a copy of the registry's
ranges. Both sides are held to one file, since a range on one side alone
labels the same listing two ways on one page.
"""

import json
from pathlib import Path

from market_protocol.symbology import _CODE_CURRENCY, _SUFFIX_TO_MIC

CONTRACT = json.loads(
    (Path(__file__).parents[2] / "web/src/lib/__tests__/__fixtures__/code_currency.json").read_text()
)


def test_the_registry_holds_the_ranges_the_web_does():
    shared = {
        _SUFFIX_TO_MIC[suffix]: tuple(tuple(rule) for rule in rules)
        for suffix, rules in CONTRACT.items()
    }
    assert shared == _CODE_CURRENCY
