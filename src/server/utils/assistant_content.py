"""Assistant content visible to the reader, shared by live attribution and replay."""

from langchain_core.messages import AIMessage

from harness.agent.middleware.plan_close_out import is_close_out_reply
from src.llms.content_utils import extract_content_with_type
from src.server.utils.text_phase import agreed_phase, block_phase


def visible_ai_content(message: AIMessage) -> tuple[str | None, str | None, str | None]:
    """Return prose, reasoning and the phase shared by all prose blocks.

    Extract one block at a time so reasoning never counts as reply text.
    A plan close-out shows only its tool calls, even if the provider kept prose.
    """
    if is_close_out_reply(message):
        return None, None, None
    content = message.content
    if content is None:
        return None, None, None
    if isinstance(content, str):
        return (content or None), None, None
    blocks = content if isinstance(content, list) else [content]
    texts: list[str] = []
    reasonings: list[str] = []
    phases: list[str | None] = []
    for block in blocks:
        if isinstance(block, str):
            if block:
                texts.append(block)
                phases.append(None)
            continue
        extracted, content_type = extract_content_with_type(block)
        if not isinstance(extracted, str) or not extracted:
            continue
        if content_type == "reasoning":
            reasonings.append(extracted)
        else:
            texts.append(extracted)
            phases.append(block_phase(block))
    phase = agreed_phase(phases)
    return (
        ("".join(texts) or None),
        ("\n\n".join(reasonings) or None),
        phase,
    )
