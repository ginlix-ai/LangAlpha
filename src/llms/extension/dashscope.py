"""ChatOpenAI subclass for DashScope (Qwen) Responses backends.

DashScope sends its thinking as ``response.reasoning_text.*``, which
langchain-openai drops, so a Qwen turn would show none.
"""

import logging

from openai.types.responses import ResponseReasoningSummaryTextDeltaEvent

from src.llms.extension.responses_stream import ScopedResponsesStream

logger = logging.getLogger(__name__)

_warned_unbridgeable = False


class ChatDashScope(ScopedResponsesStream):
    """ChatOpenAI whose raw reasoning reads as the summary OpenAI would send.

    DashScope accepts the standard Responses payload and replaying a prior
    turn's reasoning item back to it round-trips, so nothing about the request
    is overridden. Its threads are stored with the summary form, which is why it
    does not take ``ChatResponses``' one.
    """

    def _new_rescue(self):
        return _reasoning_as_summary


def _reasoning_as_summary(convert, event, *args, **kwargs):
    """Rewrite a raw-reasoning delta as the summary event upstream understands.

    Translating the event rather than the output is what keeps this from
    rotting: block shape, index bookkeeping and the v0 downgrade all stay
    upstream's. ``content_index`` becomes ``summary_index`` because both
    number the thought section, which the SSE layer reads to space sections
    apart. Reusing that number is also why this is one provider's: a backend
    emitting both reasoning families would have the two share a section. The
    ``done`` event is deliberately still dropped, since the deltas already
    aggregate to the same text.
    """
    if getattr(event, "type", None) == "response.reasoning_text.delta":
        try:
            event = ResponseReasoningSummaryTextDeltaEvent(
                type="response.reasoning_summary_text.delta",
                delta=event.delta,
                item_id=event.item_id,
                output_index=event.output_index,
                summary_index=event.content_index,
                sequence_number=event.sequence_number,
            )
        except Exception as e:
            # A shape we cannot translate is still better delivered as the
            # original chunk, which upstream drops, than as a dead turn. Warn
            # once: this fires per reasoning token, so a drifted shape would
            # otherwise write one record per token of every thought.
            global _warned_unbridgeable
            if not _warned_unbridgeable:
                _warned_unbridgeable = True
                logger.warning("Could not bridge a reasoning delta: %s", e)
    return convert(event, *args, **kwargs)
