from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from src.server.services.prompt_suggestion.digest import clipped, digest, estimated_tokens


def _call(text: str) -> AIMessage:
    return AIMessage(text, tool_calls=[{"name": "Read", "args": {}, "id": "c1"}])


def test_holds_what_was_said_and_the_final_answers_only():
    messages = [
        HumanMessage("Compare ACME and BETA"),
        _call("Let me look."),
        ToolMessage("SECRET ROWS", tool_call_id="c1"),
        AIMessage("ACME led."),
    ]
    assert digest(messages, exchange_count=4, tokens=4000) == "User: Compare ACME and BETA\n\nAssistant: ACME led."


def test_the_first_message_leads_once_the_window_leaves_it_out():
    messages = [m for i in range(6) for m in (HumanMessage(f"q{i}"), AIMessage(f"a{i}"))]
    text = digest(messages, exchange_count=2, tokens=4000)
    assert text.startswith("The conversation began with:\nUser: q0\n")
    assert [q for q in ("q1", "q2", "q3", "q4", "q5") if q in text] == ["q4", "q5"]


def test_a_turn_that_ended_with_no_answer_has_no_digest():
    assert digest([HumanMessage("q"), _call("working")], exchange_count=4, tokens=4000) == ""


def test_a_message_the_server_posted_is_not_the_persons():
    messages = [HumanMessage("<system>The analyst reported back</system>"), AIMessage("It is done.")]
    assert digest(messages, exchange_count=4, tokens=4000) == "Assistant: It is done."


def test_long_answers_keep_their_ends_and_the_whole_stays_in_size():
    answer = "START " + "filler " * 20_000 + "END"
    messages = [m for i in range(4) for m in (HumanMessage(f"q{i}"), AIMessage(answer))]
    text = digest(messages, exchange_count=4, tokens=4000)
    assert estimated_tokens(text) <= 4000
    assert "Assistant: START" in text and text.endswith("END")


def test_every_message_steered_into_a_turn_shares_one_allowance():
    steers = [HumanMessage(f"[Steering from User]\n{'more ' * 2000}{i}") for i in range(12)]
    text = digest([HumanMessage("start"), *steers, AIMessage("done " * 4000)], exchange_count=4, tokens=4000)
    assert estimated_tokens(text) <= 4000
    assert text.startswith("User: start") and "Assistant: done" in text


def test_wide_scripts_count_a_token_a_character():
    assert estimated_tokens("贵州茅台") == 4
    assert estimated_tokens(clipped("茅" * 500, 100)) <= 100


def test_a_cut_stays_in_size_where_the_ends_are_wider_than_the_middle():
    kept = clipped("茅" * 3000 + "a" * 24_000 + "台" * 3000, 2000)
    assert 1900 <= estimated_tokens(kept) <= 2000
    assert kept.startswith("茅") and kept.endswith("台")
