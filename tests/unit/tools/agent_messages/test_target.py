"""``message_agent``'s ``target``: what names a thread, and what names none."""

import pytest

from src.tools.agent_messages.target import thread_ref

ID = "3f2b8c1e-9a4d-4e57-8b6c-1d2e3f4a5b6c"
DASHLESS = ID.replace("-", "")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (ID, ID),
        (ID.upper(), ID),
        (f"  {ID}\n", ID),
        (f"<{ID}>", ID),
        (DASHLESS, ID),
        (f"https://langalpha.ai/chat/t/{ID}", ID),
        (f"<https://example.com/chat/t/{ID}>", ID),
        (f"/chat/t/{ID}", ID),
        (f"[the thread](/chat/t/{ID})", ID),
        (f"https://example.com/chat/t/{ID}?x=1", ID),
        (f"/chat/t/{ID}/", ID),
        (f"/chat/t/{DASHLESS}", ID),
        # A link names the thread whatever comes before it.
        (f"see /chat/t/{ID} please", ID),
        # Trailing junk after a bare id is no id.
        (f"{ID} please", None),
        (f"{ID}-extra", None),
        (f"/chat/t/{ID}-extra", None),
        (f"/chat/t/{ID}ff", None),
        ("the other conversation", None),
        ("/chat/t/not-a-uuid", None),
        ("", None),
        (None, None),
    ],
)
def test_the_thread_a_target_names(text, expected):
    assert thread_ref(text) == expected


def test_a_message_id_is_scoped_to_its_sending_thread():
    """Provider message and call ids are not unique across accounts, so two
    sending threads never share a message id for the same pair."""
    from src.tools.agent_messages.tool import message_id_for

    a = message_id_for("msg-1", None, "call-1", sender="thread-a")
    b = message_id_for("msg-1", None, "call-1", sender="thread-b")
    assert a and b and a != b
    assert a == message_id_for("msg-1", "another-run", "call-1", sender="thread-a")


@pytest.mark.parametrize("spelling", [str.upper, lambda t: t.replace("-", "")], ids=["upper", "bare"])
def test_a_sending_thread_spelled_another_way_gives_the_same_message_id(spelling):
    """The send counts its sender under one spelling, and the report-back
    reads the checkpoint's ids back under the canonical one."""
    from src.tools.agent_messages.tool import message_id_for

    assert message_id_for("msg-1", None, "call-1", sender=spelling(ID)) == message_id_for(
        "msg-1", None, "call-1", sender=ID
    )
