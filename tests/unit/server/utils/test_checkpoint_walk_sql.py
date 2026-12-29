"""The branch walk reads question and answer marks by where LangGraph keeps them."""

from langgraph.checkpoint.base import WRITES_IDX_MAP


def test_question_and_answer_marks_sit_at_negative_places():
    """``_BRANCH_BOUNDARIES_SQL`` looks for both under ``idx < 0``. A LangGraph
    that moved them would drop answered turns from every thread's history."""
    assert WRITES_IDX_MAP["__interrupt__"] < 0 and WRITES_IDX_MAP["__resume__"] < 0
