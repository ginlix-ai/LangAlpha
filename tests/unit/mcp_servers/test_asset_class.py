"""The commodity codes and their quote units: the registry, the tools and the web hold one list."""

import json
from pathlib import Path

from market_protocol.symbology import MINOR_UNIT_PLACES, _seed_registry
from mcp_servers._asset_class import COMMODITIES, price_places

WEB = json.loads(
    (Path(__file__).parents[3] / "web/src/lib/__tests__/__fixtures__/commodity_codes.json").read_text()
)


def test_the_registry_the_tools_and_the_web_hold_the_same_codes_and_units():
    registry = {code: MINOR_UNIT_PLACES.get(row.get("display_unit"), 0) for code, row in _seed_registry().items()
                if str(row.get("calendar_id")).startswith("FUT-")}
    assert {code: price_places(code, "commodity") for code in COMMODITIES} == registry
    assert WEB == registry
