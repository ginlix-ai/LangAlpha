"""The wakeup tool's model-facing strings equal the approved wording byte for byte.

``approved.py`` holds the strings as the reviewed drafts had them; a change
to wording.py that drifts from them is a change to prompt surface.
"""

from src.tools.wakeups import wording
from tests.unit.tools.wakeups import approved


def test_tool_results_are_the_approved_strings():
    assert wording.TOOL_RESULTS == approved.TOOL_RESULTS


def test_build_tool_results_are_the_approved_templates():
    assert wording.BUILD_TOOL_RESULTS == approved.BUILD_TOOL_RESULTS


def test_wake_lines_are_the_approved_templates():
    assert wording.WAKE_LINES == approved.WAKE_LINES
    assert wording.BUILD_WAKE_LINES == approved.BUILD_WAKE_LINES


def test_what_a_check_found_is_said_in_the_approved_words():
    assert wording.CHECK_FOUND == approved.CHECK_FOUND
    assert wording.CHECK_SPENT == approved.CHECK_SPENT
    assert wording.CHECK_EARLIER == approved.CHECK_EARLIER
    assert wording.CHECK_EARLIER_LINE == approved.CHECK_EARLIER_LINE
    assert wording.CHECK_IS_DATA == approved.CHECK_IS_DATA


def test_cancel_rows_and_quiet_hint_are_the_approved_strings():
    assert wording.CANCEL_ROW_ONE == approved.CANCEL_ROW_ONE
    assert wording.CANCEL_ROW_MANY == approved.CANCEL_ROW_MANY
    assert wording.CANCEL_ROW_SETTING_OFF == approved.CANCEL_ROW_SETTING_OFF
    assert wording.WAKE_QUIET_HINT == approved.WAKE_QUIET_HINT
    assert wording.WAKE_NOTE == approved.WAKE_NOTE


def test_placement_lines_are_the_approved_templates():
    assert wording.PLACED_LINES == approved.PLACED_LINES
    assert wording.PLACED_AT_AVG == approved.PLACED_AT_AVG
    assert wording.PLACED_WATCH == approved.PLACED_WATCH
