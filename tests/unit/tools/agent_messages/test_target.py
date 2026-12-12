"""``message_agent``'s ``to``: what names a thread, and what names none."""

import pytest

from src.tools.agent_messages.target import parse_thread_target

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
    assert parse_thread_target(text) == expected
