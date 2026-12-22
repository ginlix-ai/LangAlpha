"""ChatOpenAI subclass for Codex store=false backends.

Layers three Codex-specific fixes on ChatOpenAI: system messages go out as
developer messages, the shape codex-rs sends; a module-level guard coerces a
null ``response.output``, which the chatgpt.com backend has sent on terminal
stream frames, to ``[]`` before langchain iterates it; and its streams replay
the arguments of parallel tool calls, which that backend sends only in
``.done`` events. Cross-turn
reasoning continuity relies on ``include: ["reasoning.encrypted_content"]``;
langchain-openai (>=1.3.4) drops unpersisted ids under store=false and keeps
encrypted reasoning items itself, so no request-side id stripping is done here.
"""

import logging

from openai.types.responses import ResponseFunctionCallArgumentsDeltaEvent

from src.llms.extension.responses_stream import ScopedResponsesStream

logger = logging.getLogger(__name__)

CODEX_ORIGINATOR = "codex_cli_rs"
CODEX_PROVIDER = "codex-oauth"


def codex_client_version() -> str:
    """The Codex CLI version this server presents itself as.

    One value, ``client_version`` on ``codex-oauth`` in providers.json, for the
    request path and the model list: the backend gates which models an account
    sees on it (each model names a minimum: 0.164.0 hid GPT-6.2, which needs
    0.166.0), so the two must never disagree and the value must keep up with
    the newest model shipped.
    """
    from src.llms.llm import LLM

    return LLM.get_model_config().get_provider_info(CODEX_PROVIDER)["client_version"]


def codex_identity_headers() -> dict[str, str]:
    """The first-party client identity the codex backend requires.

    Without an originator naming a known client and a User-Agent carrying the
    matching ``<originator>/`` prefix, newer models 404 "Model not found".
    """
    return {"originator": CODEX_ORIGINATOR, "User-Agent": f"{CODEX_ORIGINATOR}/{codex_client_version()}"}


# Header spellings the first-party codex clients send the session in: codex-rs
# session-id/thread-id, opencode/hermes session_id.
_SESSION_HEADERS = ("session-id", "thread-id", "session_id")

# Fields the codex backend leaves out of a Responses stream on request, as
# codex-rs asks for them (``build_responses_headers``, ``with_default_stream_exclusions``):
# the tool list echoed on created, in_progress and completed, per-item usage,
# sequence numbers on text deltas, and the ciphertext on a reasoning item's
# ``added``, which langchain-openai discards for the complete one on ``done``.
# Nothing reads any of them, and on a short turn they are most of the download.
# api.openai.com ignores both headers.
_STREAM_EXCLUSIONS = {
    "x-codex-exclude": "tools,usage.attribution",
    "x-codex-exclude-stream-fields": "delta.sequence_number,reasoning.added.encrypted_content",
}


def codex_request_headers(pinned: dict[str, str], session_id: str | None) -> dict[str, str]:
    """The headers codex-rs sends, under the ones a model's config pins.

    A pin wins over a default of the same name in any case, so the two never
    contradict each other on the wire. The session headers are the cache
    affinity: the backend routes its prompt cache by them, not by
    ``prompt_cache_key`` (wire-tested ~3x fewer warm-chain misses).
    """
    defaults = {**codex_identity_headers(), **_STREAM_EXCLUSIONS}
    if session_id:
        defaults |= dict.fromkeys(_SESSION_HEADERS, session_id)
    taken = {name.lower() for name in pinned}
    return {**{name: value for name, value in defaults.items() if name.lower() not in taken}, **pinned}


_warned_unreplayable = False


class _ArgumentsSentWhole:
    """Keeps the arguments a stream sends only in
    ``response.function_call_arguments.done``.

    For a response with parallel tool calls the backend sends each call's
    arguments only there. langchain-openai 1.8 emits those at the ``.done``
    itself, but on the latest call's block, so when every call is added before
    the first ``.done`` the arguments land on the last call and the others reach
    their tools with ``{}``. This holds each call still owed its arguments, by
    item id, with the content and output indexes upstream gave it.

    Upstream builds a call's arguments from deltas plus whatever the item
    carried when it was added, so a call that got either is never owed:
    replaying its ``.done`` would double them, in the tool call and in the
    item sent back next turn. An owed call's ``.done`` is replayed as the one
    delta upstream reads, at the indexes the call was given when added, since
    upstream would otherwise number it by the latest call and a ``.done``
    arriving after a later call's ``added`` would land on that one. The output
    index is the one upstream settled on for the ``added``, not the ``.done``'s
    own: the API can report a later one on the ``.done``, and langchain-openai
    1.7 pins each item to its first. The running indexes go back unchanged, as
    a real delta for that call would leave them.
    """

    def __init__(self) -> None:
        self._owed: dict[str, tuple[int, int]] = {}

    def __call__(self, convert, event, *args, **kwargs):
        event_type = getattr(event, "type", None)
        if event_type == "response.output_item.added":
            result = convert(event, *args, **kwargs)
            item = event.item
            if getattr(item, "type", None) == "function_call" and not item.arguments:
                self._owed[item.id] = (result[0], result[1])
            return result
        if event_type == "response.function_call_arguments.delta":
            self._owed.pop(event.item_id, None)
        elif event_type == "response.function_call_arguments.done":
            owed = self._owed.pop(event.item_id, None)
            if owed is not None and event.arguments and len(args) >= 3:
                index, output_index = owed
                try:
                    delta = ResponseFunctionCallArgumentsDeltaEvent(
                        type="response.function_call_arguments.delta",
                        delta=event.arguments,
                        item_id=event.item_id,
                        output_index=output_index,
                        sequence_number=event.sequence_number,
                    )
                except Exception as e:
                    # The call then reaches its tool with ``{}``, as it did before
                    # the rescue, rather than the stream dying on a frame we
                    # cannot rebuild.
                    global _warned_unreplayable
                    if not _warned_unreplayable:
                        _warned_unreplayable = True
                        logger.warning("Could not replay a function call's arguments: %s", e)
                else:
                    *_, generation = convert(delta, index, output_index, *args[2:], **kwargs)
                    return (*args[:3], generation)
        return convert(event, *args, **kwargs)


class ChatCodexOpenAI(ScopedResponsesStream):
    """ChatOpenAI for Codex store=false backends.

    Encrypted reasoning items are replayed as-is for cross-turn continuity
    (langchain-openai handles store=false id dropping).
    """

    def _new_rescue(self):
        return _ArgumentsSentWhole()

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        """Send each system message as a developer message where it stands.

        Developer is what codex-rs sends, so it is the shape this backend is
        built for; it refused ``role:"system"`` before and accepts it today only
        unannounced. Never the top-level ``instructions`` field: GPT-6.2 leaves
        it out of the cached prefix (7-33% warm hits against 95%).
        """
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        for item in payload.get("input") or ():
            if isinstance(item, dict) and item.get("role") == "system":
                item["role"] = "developer"
        return payload


def _install_responses_output_guard() -> None:
    """Coerce a null Responses-API ``output`` to ``[]`` before langchain iterates it.

    The chatgpt.com Codex backend ships ``response.output = null`` on terminal
    stream frames. langchain_openai (through 1.3.5, latest) iterates it unguarded
    in ``_construct_lc_result_from_responses_api`` and raises
    ``TypeError('NoneType' object is not iterable)``, killing the turn. The
    backend rejects the request-side ``exclude`` workaround with HTTP 400, so we
    patch the single chokepoint all read paths (sync, async, streaming) funnel
    through. Streamed text is already captured from ``output_text.delta`` events,
    so an empty terminal output loses no content.

    Remove once langchain_openai guards ``response.output`` upstream — the guard
    then becomes a no-op (it only mutates when ``output`` is None).
    """
    try:
        import langchain_openai.chat_models.base as _base

        orig = _base._construct_lc_result_from_responses_api
    except (ImportError, AttributeError):
        # langchain_openai internals moved. Degrade to no guard rather than
        # breaking module import (which would take down all codex-oauth).
        logger.warning(
            "[codex] Responses output guard not installed — "
            "langchain_openai._construct_lc_result_from_responses_api is gone; "
            "codex-oauth may crash on a null terminal output frame"
        )
        return

    if getattr(orig, "_codex_output_guarded", False):
        return

    def _guarded(response, *args, **kwargs):
        if getattr(response, "output", None) is None:
            logger.debug("[codex] coerced null Responses output to [] (backend sent output=null)")
            try:
                response.output = []
            except Exception:
                # Response isn't frozen today, so the line above succeeds. Kept as
                # insurance: a frozen SDK model would raise pydantic ValidationError
                # (not TypeError), and object.__setattr__ bypasses the frozen check.
                object.__setattr__(response, "output", [])
        return orig(response, *args, **kwargs)

    _guarded._codex_output_guarded = True
    _base._construct_lc_result_from_responses_api = _guarded


_install_responses_output_guard()
