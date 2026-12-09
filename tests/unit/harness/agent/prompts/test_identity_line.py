"""The system prompt's first line: the product's identity, then what a pack
says the agent does. LangAlpha's line is held to its exact bytes, and an agent
without finance does not open as an investment research agent."""

from harness.agent.prompts import get_loader

IDENTITY = "You are LangAlpha Agent, created by Ginlix AI."
LANGALPHA = (
    IDENTITY + " You are an investment research agent specializing in financial"
    " analysis, market research, and trading strategy. You help users with equity"
    " research, portfolio analysis, SEC filings, economic data, and data-driven"
    " investment decisions \u2014 producing professional reports, visualizations,"
    " and quantitative models."
)


def _first_lines() -> set[str]:
    loader = get_loader()
    return {
        loader.get_system_prompt(current_time="x", role=role, guidance=guidance).split("\n")[0]
        for role in ("analyst", "chief_of_staff")
        for guidance in ("lean", "detailed")
    }


def test_with_finance_the_line_is_langalphas(deploy):
    deploy("finance")
    assert _first_lines() == {LANGALPHA}


def test_with_no_pack_the_line_is_the_identity_alone(without_finance):
    assert _first_lines() == {IDENTITY}


def test_with_nothing_installed_the_line_is_the_identity_alone(alone):
    assert _first_lines() == {IDENTITY}
