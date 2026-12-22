from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from harness.agent.middleware.steering import SteeredReport, _steering_message
from src.server.services.prompt_suggestion.digest import clipped, digest, estimated_tokens


def _call(text: str) -> AIMessage:
    return AIMessage(text, tool_calls=[{"name": "Read", "args": {}, "id": "c1"}])


def _sent_mid_turn(text: str, sender: str = "user") -> HumanMessage:
    """As ``SteeringMiddleware`` delivers it."""
    return _steering_message([SteeredReport("j", text, kind="steer", sender=sender)], "run-1", 0.0)[0]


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
    assert text.startswith("User: start\n") and text.count("User: more") == 7 and "Assistant: done" in text


def test_wide_scripts_count_a_token_a_character():
    assert estimated_tokens("贵州茅台") == 4
    assert estimated_tokens(clipped("茅" * 500, 100)) <= 100


def test_a_cut_stays_in_size_where_the_ends_are_wider_than_the_middle():
    kept = clipped("茅" * 3000 + "a" * 24_000 + "台" * 3000, 2000)
    assert 1900 <= estimated_tokens(kept) <= 2000
    assert kept.startswith("茅") and kept.endswith("台")


def test_a_message_sent_while_the_agent_worked_is_in_it():
    messages = [HumanMessage("Compare ACME and BETA"), _call(""), _sent_mid_turn("add margins"), AIMessage("Done.")]
    assert digest(messages, exchange_count=4, tokens=4000) == (
        "User: Compare ACME and BETA\n\nUser: add margins\n\nAssistant: Done."
    )


def test_a_message_that_came_after_the_answer_follows_it():
    messages = [HumanMessage("q"), AIMessage("a"), _sent_mid_turn("and BETA?"), AIMessage("b")]
    assert digest(messages, exchange_count=4, tokens=4000) == "User: q\n\nAssistant: a\n\nUser: and BETA?\n\nAssistant: b"


def test_what_another_agent_sent_mid_turn_is_nobodys_message():
    messages = [HumanMessage("q"), _sent_mid_turn("hurry", sender="chief_of_staff"), AIMessage("a")]
    assert digest(messages, exchange_count=4, tokens=4000) == "User: q\n\nAssistant: a"


def test_messages_a_turn_has_room_for_are_whole():
    long = "word " * 380
    messages = [HumanMessage(long), _sent_mid_turn("add margins"), AIMessage("a")]
    assert digest(messages, exchange_count=4, tokens=4000).startswith(f"User: {long.strip()}\n\nUser: add margins")


def test_every_short_message_of_a_turn_is_kept():
    messages = [HumanMessage("start"), *[_sent_mid_turn(f"and {i}") for i in range(12)], AIMessage("a")]
    assert digest(messages, exchange_count=4, tokens=4000).count("User: and") == 12


def test_words_sent_ahead_of_a_turn_are_answered_with_its_message():
    messages = [HumanMessage("q"), AIMessage("a"), _sent_mid_turn("and KBE"), HumanMessage("Compare fees"), AIMessage("b")]
    assert digest(messages, exchange_count=1, tokens=4000).endswith("User: and KBE\n\nUser: Compare fees\n\nAssistant: b")
