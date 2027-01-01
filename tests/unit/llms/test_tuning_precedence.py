"""One precedence rule, two implementations, one fixture.

``resolve_tuning_field`` and ``resolveTuningField`` in
``web/src/lib/modelTuning.ts`` answer the same question on either side of the
wire, so the cases live in JSON and a change on one side fails the other's
suite. Locating the profile is not part of that contract: the TypeScript
resolver is handed both layers already selected, so the selection and
malformed-shape cases are Python's alone, in ``test_preferences.py``.
"""

import json
from pathlib import Path

import pytest

from src.llms.preferences import TUNING_FIELDS, Tuning, resolve_tuning, resolve_tuning_field

CONTRACT = json.loads(
    (Path(__file__).parents[3] / "web/src/lib/__tests__/__fixtures__/tuning_precedence.json").read_text()
)

MODEL = "m1"


def test_contract_covers_every_tuning_field():
    assert sorted(CONTRACT["fields"]) == sorted(TUNING_FIELDS)


@pytest.mark.parametrize("case", CONTRACT["cases"], ids=lambda c: c["name"])
def test_shared_precedence(case):
    model_pref = {**case["account"], "profiles": {MODEL: case["profile"]}}
    assert resolve_tuning_field(model_pref, MODEL, case["field"]) == case["expected"]


def test_resolve_tuning_agrees_with_the_single_field_resolver():
    model_pref = {
        "prompt_guidance": "lean",
        "compaction_profile": "moderate",
        "reasoning_effort": "low",
        "speed": "fast",
        "native_compaction": False,
        "profiles": {
            MODEL: {"reasoning_effort": "high", "speed": "standard", "native_compaction": True}
        },
    }
    tuning = resolve_tuning(model_pref, MODEL)

    assert tuning == Tuning(
        prompt_guidance="lean",
        compaction_profile="moderate",
        reasoning_effort="high",
        speed="standard",
        native_compaction=True,
    )
    for field in TUNING_FIELDS:
        assert getattr(tuning, field) == resolve_tuning_field(model_pref, MODEL, field)
