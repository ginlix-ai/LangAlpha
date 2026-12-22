"""Monkey-patches for upstream library bugs."""

import functools
import logging
from types import SimpleNamespace

from src.llms.anthropic_betas import client_betas

logger = logging.getLogger(__name__)

_USAGE_KEYS = (
    "input_tokens",
    "output_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
)
_CACHE_CREATION_KEYS = ("ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens")


def _get(value, key, default):
    """``key`` of a dict or an SDK object alike, ``default`` when it is unset."""
    found = value.get(key) if isinstance(value, dict) else getattr(value, key, None)
    return found or default


def _billed_usage(anthropic_usage):
    """The usage a response is billed for.

    A response that ran more than one iteration (an on-demand compaction, whose
    top-level counts are all zero) reports each in ``usage.iterations``, and
    only their sum is what was billed.
    """
    iterations = getattr(anthropic_usage, "iterations", None)
    if not iterations:
        return anthropic_usage
    totals = {key: sum(_get(it, key, 0) for it in iterations) for key in _USAGE_KEYS}
    cache_creation = {
        key: sum(_get(_get(it, "cache_creation", {}), key, 0) for it in iterations)
        for key in _CACHE_CREATION_KEYS
    }
    thinking = [_get(it, "output_tokens_details", {}) for it in iterations]
    details = (
        SimpleNamespace(thinking_tokens=sum(_get(d, "thinking_tokens", 0) for d in thinking))
        if any(d for d in thinking)
        else None
    )
    return SimpleNamespace(
        **totals, cache_creation=cache_creation, output_tokens_details=details
    )


def _patch_langchain_anthropic_usage_metadata():
    """Count usage reported per iteration (``_billed_usage``)."""
    try:
        import langchain_anthropic.chat_models as chat_models
        from pydantic import BaseModel

        original_fn = chat_models._create_usage_metadata
        if getattr(original_fn, "_is_patched", False):
            return

        def _patched(anthropic_usage: BaseModel):
            return original_fn(_billed_usage(anthropic_usage))

        _patched._is_patched = True
        chat_models._create_usage_metadata = _patched
        logger.debug("Patched langchain_anthropic._create_usage_metadata for iterations")
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic: {e}")


def _patch_langchain_anthropic_context_management():
    """Keep an unmodelled ``context_management`` stream field from killing the call.

    Some Anthropic-compatible proxies put it on the final ``message_delta``. The
    SDK's event model has no such field, so it lands in pydantic extras as a plain
    dict, and langchain-anthropic calls ``.model_dump()`` on it. The dict goes to
    ``response_metadata`` as-is, where the typed path would have put its dump.
    """
    try:
        from langchain_anthropic.chat_models import ChatAnthropic

        original_fn = ChatAnthropic._make_message_chunk_from_anthropic_event
        if getattr(original_fn, "_is_patched", False):
            return

        def _patched(self, event, *args, **kwargs):
            raw = None
            if getattr(event, "type", None) == "message_delta":
                raw = getattr(event, "context_management", None)
            if raw is None or hasattr(raw, "model_dump"):
                return original_fn(self, event, *args, **kwargs)

            # The event is the stream's own object, so the original gets a copy.
            stripped = event.model_copy()
            (stripped.__pydantic_extra__ or {}).pop("context_management", None)
            chunk, block_start_event = original_fn(self, stripped, *args, **kwargs)
            if chunk is not None and isinstance(raw, dict):
                chunk.response_metadata["context_management"] = raw
            return chunk, block_start_event

        _patched._is_patched = True
        ChatAnthropic._make_message_chunk_from_anthropic_event = _patched
        logger.debug("Patched ChatAnthropic stream event for a dict context_management")
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic context_management: {e}")


def _patch_langchain_anthropic_compaction_block():
    """Keep an on-demand compaction block a stream carries.

    The block arrives whole on its ``content_block_start`` event, with no
    deltas after it, and langchain-anthropic 1.7.6 turns only text, thinking
    and tool blocks on that event into a chunk, so a streamed compaction
    request came back empty.
    """
    try:
        from langchain_anthropic.chat_models import ChatAnthropic
        from langchain_core.messages import AIMessageChunk

        original = ChatAnthropic._make_message_chunk_from_anthropic_event
        # Its own marker: the context_management patch wraps the same method,
        # and a shared one would have the second to install skip itself.
        # ``wraps`` carries that patch's marker up, so it still finds itself.
        if getattr(original, "_keeps_compaction_blocks", False):
            return

        @functools.wraps(original)
        def _patched(self, event, *args, **kwargs):
            block = getattr(event, "content_block", None)
            if event.type == "content_block_start" and getattr(block, "type", None) == "compaction":
                content = block.model_dump(exclude_none=True)
                content["index"] = event.index
                return AIMessageChunk(content=[content]), event
            return original(self, event, *args, **kwargs)

        _patched._keeps_compaction_blocks = True
        ChatAnthropic._make_message_chunk_from_anthropic_event = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic compaction streaming: {e}")


def _patch_langchain_anthropic_input_transformations():
    """Keep the API's ``input_transformations`` on a streamed answer, verbatim.

    It lists the earlier thinking blocks the API dropped from the request, or
    let through unchecked, before the model read it, and a stream sends it on
    ``message_start``, of which langchain-anthropic 1.7.6 keeps only the model
    name. A non-streamed answer already keeps it: the body's extra fields go
    to ``llm_output``, which langchain-core merges into the message's
    metadata. Kept as the API sent it: later checks add types and reasons.
    """
    try:
        from langchain_anthropic.chat_models import ChatAnthropic

        from src.llms.input_transformations import INPUT_TRANSFORMATIONS, keep_input_transformations

        original = ChatAnthropic._make_message_chunk_from_anthropic_event
        if getattr(original, "_keeps_input_transformations", False):
            return

        @functools.wraps(original)
        def _patched(self, event, *args, **kwargs):
            chunk, block_start_event = original(self, event, *args, **kwargs)
            if chunk is not None and getattr(event, "type", None) == "message_start":
                found = getattr(event.message, INPUT_TRANSFORMATIONS, None)
                if isinstance(found, list):
                    keep_input_transformations(chunk.response_metadata, found)
            return chunk, block_start_event

        _patched._keeps_input_transformations = True
        ChatAnthropic._make_message_chunk_from_anthropic_event = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic input_transformations: {e}")


def _patch_langchain_openai_input_transformations():
    """Keep the Responses API's ``input_transformations`` on an answer, verbatim.

    It lists each earlier reasoning item the API removed from the request
    before the model read it, by ``id`` and ``reason`` (``prefix_mismatch``
    once anything ahead of the item changed, from GPT-6.2 on), and
    langchain-openai 1.7 keeps only a fixed set of response fields. Every read
    path, a stream's terminal event included, builds its message through
    ``_construct_lc_result_from_responses_api``, so the list is put on the
    message there, and only when it names something.
    """
    try:
        import langchain_openai.chat_models.base as base

        from src.llms.input_transformations import INPUT_TRANSFORMATIONS, keep_input_transformations

        original = base._construct_lc_result_from_responses_api
        if getattr(original, "_keeps_input_transformations", False):
            return

        @functools.wraps(original)
        def _patched(response, *args, **kwargs):
            result = original(response, *args, **kwargs)
            found = getattr(response, INPUT_TRANSFORMATIONS, None)
            if isinstance(found, list) and found and result.generations:
                keep_input_transformations(result.generations[0].message.response_metadata, found)
            return result

        _patched._keeps_input_transformations = True
        base._construct_lc_result_from_responses_api = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_openai input_transformations: {e}")


def _patch_langchain_openai_compaction_trigger():
    """Ask OpenAI to compact where a Responses request carries the
    compaction marker (``provider_compaction.compaction_settings``).

    OpenAI compacts in an ordinary request whose input ends with a
    ``compaction_trigger`` item, the request Codex sends, and langchain-openai
    1.3 has no message for it: such a content block is dropped from the input.
    Turning Claude's marker into it here keeps one request for both, shaped by
    every middleware on the way and reading the turn's prompt cache.
    """
    try:
        from langchain_openai.chat_models.base import BaseChatOpenAI

        original = BaseChatOpenAI._get_request_payload
        if getattr(original, "_is_patched", False):
            return

        def _patched(self, input_, *, stop=None, **kwargs):
            payload = original(self, input_, stop=stop, **kwargs)
            extra = payload.get("extra_body")
            if isinstance(extra, dict) and "compaction" in extra and "input" in payload:
                rest = {k: v for k, v in extra.items() if k != "compaction"}
                if rest:
                    payload["extra_body"] = rest
                else:
                    payload.pop("extra_body")
                payload["input"] = [*payload["input"], {"type": "compaction_trigger"}]
            return payload

        _patched._is_patched = True
        BaseChatOpenAI._get_request_payload = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_openai compaction trigger: {e}")


def _patch_langchain_openai_reasoning_status():
    """Send back a streamed reasoning item as ``completed``.

    langchain-openai 1.7 builds a streamed reasoning item from its
    ``output_item.added`` event, which says ``in_progress``, and takes only the
    encrypted content from the ``done`` event, so the stored item keeps the
    stale status. OpenAI ignores it on input; Kimi Code refuses the request
    with a 400. An item being sent back has finished, whatever it was saved as.
    """
    try:
        from langchain_openai.chat_models.base import BaseChatOpenAI

        original = BaseChatOpenAI._get_request_payload
        if getattr(original, "_completes_reasoning", False):
            return

        @functools.wraps(original)
        def _patched(self, input_, *, stop=None, **kwargs):
            payload = original(self, input_, stop=stop, **kwargs)
            items = payload.get("input")
            if isinstance(items, list):
                payload["input"] = [
                    {**item, "status": "completed"}
                    if isinstance(item, dict)
                    and item.get("type") == "reasoning"
                    and item.get("status") == "in_progress"
                    else item
                    for item in items
                ]
            return payload

        _patched._completes_reasoning = True
        BaseChatOpenAI._get_request_payload = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_openai reasoning status: {e}")


def _patch_langchain_openai_tool_strictness():
    """Send a Responses function tool without ``strict`` when nothing set it.

    From 1.8.11 langchain-openai adds ``strict: false`` to each. Left unset,
    OpenAI turns strict mode on, so a GPT model has to fill in every parameter;
    ``false`` lets it leave the optional ones out. That changes how the agent
    calls its tools, and adds a field for every other Responses endpoint to
    accept, so it is a change to measure and not one to take with an upgrade.
    """
    try:
        import langchain_openai.chat_models.base as base

        unset = base._LEAVE_STRICT_UNSET_KWARG
        original = base.BaseChatOpenAI._get_request_payload
        if getattr(original, "_leaves_strict_unset", False):
            return

        @functools.wraps(original)
        def _patched(self, input_, *, stop=None, **kwargs):
            return original(self, input_, stop=stop, **{**kwargs, unset: True})

        _patched._leaves_strict_unset = True
        base.BaseChatOpenAI._get_request_payload = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_openai tool strictness: {e}")


def _patch_openai_error_text():
    """Say what a refusal said when its body has no ``error.message``.

    The SDK words a refusal by that field alone, and by a bare status when it is
    missing: xAI's ``{"code", "error"}``, Codex's ``{"detail"}``, a local
    server's plain sentence. The text is what the user is shown and what
    ``provider_errors`` reads the reason from. Bounded, since a body can quote
    the request back.
    """
    try:
        from openai._base_client import BaseClient

        original = BaseClient._parse_status_error_response
        if getattr(original, "_keeps_body", False):
            return

        @functools.wraps(original)
        def _patched(response):
            text, body = original(response)
            if body and text == f"Error code: {response.status_code}":
                text = f"{text} - {str(body)[:2000]}"
            return text, body

        _patched._keeps_body = True
        BaseClient._parse_status_error_response = staticmethod(_patched)
    except Exception as e:
        logger.warning(f"Failed to patch the openai error text: {e}")


def _patch_anthropic_api_key_header():
    """Send an API key as ``X-Api-Key``, as anthropic 1.x did.

    From 2.0 the SDK sends it as ``Authorization: Bearer``. Anthropic's own API
    takes either, but the same client also serves every other host that speaks
    this API, a user's own gateway among them, and one that reads only
    ``X-Api-Key`` would refuse every call. A subscription's token is an
    ``auth_token`` and keeps ``Authorization``.
    """

    def _api_key_auth(self) -> dict[str, str]:
        return {} if self.api_key is None else {"X-Api-Key": self.api_key}

    try:
        import anthropic

        clients = (anthropic.Anthropic, anthropic.AsyncAnthropic)
        # Both or neither, so the two never sign differently.
        if not all("_api_key_auth" in vars(client) for client in clients):
            raise AttributeError("the SDK's clients have no _api_key_auth")
        for client in clients:
            client._api_key_auth = property(_api_key_auth)
    except Exception as e:
        logger.warning(f"Failed to patch the anthropic API key header: {e}")


def _patch_langchain_anthropic_header_betas():
    """Keep the client's own betas on a request that names betas.

    A request's ``betas`` replace the ``anthropic-beta`` header the client was
    built with (the SDK sends them as that header), and
    langchain-anthropic 1.7.6 adds one there by itself for some tools, content
    and settings. Either way the header's betas would be gone from the call:
    on the OAuth route what authenticates it, and the manifest's, which let
    ``thinking.block_binding`` through. So
    they lead the list, ahead of the client's ``betas`` field, which a
    call-time list replaces too.
    """
    try:
        from langchain_anthropic.chat_models import ChatAnthropic

        original = ChatAnthropic._get_request_payload
        if getattr(original, "_keeps_header_betas", False):
            return

        @functools.wraps(original)
        def _patched(self, input_, *, stop=None, **kwargs):
            payload = original(self, input_, stop=stop, **kwargs)
            if payload.get("betas"):
                payload["betas"] = list(dict.fromkeys([*client_betas(self), *payload["betas"]]))
            return payload

        _patched._keeps_header_betas = True
        ChatAnthropic._get_request_payload = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic header betas: {e}")


def _patch_langchain_anthropic_cache_scope():
    """Place a request's cache markers as the call's scope says
    (``src.llms.cache_markers.cache_scope``); a call outside any scope goes
    out as built. The subscription client builds on this method, so it gets
    the scope before its own hour."""
    try:
        from langchain_anthropic.chat_models import ChatAnthropic

        from src.llms.cache_markers import scoped

        original = ChatAnthropic._get_request_payload
        if getattr(original, "_places_scoped_markers", False):
            return

        @functools.wraps(original)
        def _patched(self, input_, *, stop=None, **kwargs):
            return scoped(original(self, input_, stop=stop, **kwargs))

        _patched._places_scoped_markers = True
        ChatAnthropic._get_request_payload = _patched
    except Exception as e:
        logger.warning(f"Failed to patch langchain_anthropic cache scope: {e}")
