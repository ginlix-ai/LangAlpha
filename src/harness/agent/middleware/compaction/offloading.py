"""Offloading: the view that re-applies recorded offloads to each model call,
the choice of what Tier 1 hides, and the backend files that keep what inline
attachments cut."""

import base64
import hashlib
import logging
import uuid
from collections.abc import Mapping
from typing import Any

from langchain_core.messages import AIMessage, AnyMessage, ToolMessage
from langgraph.config import get_config

from harness.core.paths import WorkspaceLayout
from harness.agent.middleware.file_operations.multimodal_strip import remove_attachments
from harness.agent.middleware.thinking_binding import (
    checked_thinking_end,
    unsent_thinking,
    without_thinking,
)
from src.llms.attachment_payload import FILE_BLOCK_TYPES
from harness.agent.middleware.compaction.types import OffloadSettings, TRUNCATABLE_TOOLS
from harness.agent.middleware.compaction.utils import (
    get_effective_messages,
    oversized_arg_calls,
    pdf_pages,
    read_ahead,
    read_offload_marker,
    stale_read_ids,
    strip_base64_from_messages,
    truncate_tool_call,
)
from harness.agent.transcript import TranscriptTarget, Window
from harness.agent.transcript.pointer import TranscriptTurns

logger = logging.getLogger(__name__)

#: Tool call ids in two sets: the calls whose arguments are cut, and the
#: Read calls whose results are hidden.
Offloads = tuple[set[str], set[str]]


def tool_call_ids(messages: list[AnyMessage]) -> set[str]:
    return {
        tc["id"]
        for msg in messages
        if isinstance(msg, AIMessage)
        for tc in msg.tool_calls or ()
        if tc.get("id")
    }


def arg_offload_marker(path: str, call_id: str, *, shell: bool = True) -> str:
    if not shell:
        return (
            f"... [argument cut here. Its full call is in {path}: Grep that file for "
            f'{call_id} (output_mode="content"), then Read the tool_call line it names '
            f"with offset set to its line number minus 1 and limit=1]"
        )
    return (
        f"... [argument cut here. Its full call is in {path}; read it with "
        f"jq -c 'select(.call_id==\"{call_id}\" and .type==\"tool_call\") "
        f"| .args' {path}]"
    )


def recorded_offloads(state: Mapping[str, Any]) -> Offloads:
    return (
        set(state.get("_offloaded_tool_call_ids") or ()),
        set(state.get("_offloaded_read_result_ids") or ()),
    )


def removed_attachments(state: Mapping[str, Any]) -> set[str]:
    return set(state.get("_removed_attachment_ids") or ())


def record_offloads(state: Mapping[str, Any], args: set[str], reads: set[str]) -> dict[str, Any]:
    """The state update adding ``args`` and ``reads`` to what ``state`` has
    recorded, and counting them in each set's running total, which outlives
    the ids a compaction later drops. A set with nothing to add is left out:
    each write is a new checkpoint blob, and they live as long as the thread.

    New cuts also drop the cached token counts, which measured the view
    before them: left in place, the next call would compact a context the
    cuts may have brought under the threshold.
    """
    known_args, known_reads = recorded_offloads(state)
    update: dict[str, Any] = {}
    for ids, known, key, total_key in (
        (args, known_args, "_offloaded_tool_call_ids", "_offloaded_args_total"),
        (reads, known_reads, "_offloaded_read_result_ids", "_offloaded_reads_total"),
    ):
        if ids:
            update[key] = known | ids
            update[total_key] = _total(state, total_key) + len(ids - known)
    if update:
        update["_cached_input_tokens"] = update["_cached_output_tokens"] = 0
    return update


def _total(state: Mapping[str, Any], key: str) -> int:
    value = state.get(key)
    return value if isinstance(value, int) else 0


def select_offloads(
    effective: list[AnyMessage], settings: OffloadSettings, recorded: Offloads
) -> Offloads:
    """New (arg ids, read ids) to hide among the effective messages before
    the newest ``settings.keep_messages``, leaving out those ``recorded``.

    Only after the last answer whose thinking is checked
    (``checked_thinking_end``): a cut ahead of it would invalidate that
    thinking for good, which no saving is worth. On a Claude thread with
    thinking on that leaves nothing older than the newest messages to hide.
    """
    start = checked_thinking_end(effective)
    cutoff = len(effective) - settings.keep_messages
    if cutoff <= start:
        return set(), set()
    arg_ids, read_ids = recorded
    after = effective[start:]
    results = {msg.tool_call_id for msg in after if isinstance(msg, ToolMessage)}
    return (
        oversized_arg_calls(after, cutoff - start, settings.max_length) - arg_ids,
        (stale_read_ids(effective, cutoff) & results) - read_ids,
    )


def is_idle(state: Mapping[str, Any], settings: OffloadSettings, now: float) -> bool:
    """Whether the model last answered at least ``settings.idle_seconds``
    before ``now``. A thread with no recorded answer time (its first turn,
    or one from before the time was kept) waits for one."""
    last = state.get("_last_model_response_at")
    return settings.idle_seconds is not None and bool(last) and now - last >= settings.idle_seconds


async def offload_view(
    messages: list[AnyMessage],
    state: Mapping[str, Any],
    *,
    max_length: int,
    transcript: TranscriptTarget | None,
    shell: bool = True,
) -> list[AnyMessage]:
    """What the model is sent of ``messages``: the view after ``state``'s
    last summary, with every offload ``state`` recorded applied and the
    attachments it removed to fit the context window taken out.

    An offload is a view over the checkpoint, not a rewrite of it: the id sets
    are the record, and every call cuts them again, so a call cut once stays
    cut and the prompt cache holds. A cut argument points at its call in the
    file of its turn in ``transcript``. Where nothing serves one
    (``transcript`` is None) arguments stay whole until something does, since
    a pointer there would name a file nothing can read. ``shell`` says whether
    Bash sees that file, which decides how the pointer says to read it.
    """
    effective = get_effective_messages(messages, state.get("_summarization_event"))
    arg_ids, read_ids = recorded_offloads(state)
    turns = (
        TranscriptTurns.of(transcript, messages, window=Window.of(state))
        if arg_ids and transcript is not None
        else None
    )
    view = apply_recorded_offloads(effective, arg_ids, read_ids, max_length, turns, shell=shell)
    removed = removed_attachments(state)
    # A removed PDF's placeholder gives its page count, which a block with no
    # stamp is parsed for.
    await read_ahead(msg for msg in view if getattr(msg, "id", None) in removed)
    return without_thinking(
        remove_attachments(view, removed, pages=pdf_pages), unsent_thinking(state)
    )


def apply_recorded_offloads(
    messages: list[AnyMessage],
    arg_ids: set[str],
    read_ids: set[str],
    max_length: int,
    turns: TranscriptTurns | None,
    *,
    shell: bool = True,
) -> list[AnyMessage]:
    """Cut every recorded offload in ``messages``, an argument only where
    ``turns`` names the file that keeps it. Each id is checked against its
    tool, so an arg id never blanks a result and a read id only replaces a
    Read result."""
    if not read_ids and (not arg_ids or turns is None):
        return messages

    read_paths: dict[str, str] = {}
    out: list[AnyMessage] = []
    changed = False
    for msg in messages:
        if isinstance(msg, AIMessage) and msg.tool_calls:
            calls = []
            msg_changed = False
            path = turns.path(msg.id) if turns is not None else None
            for tc in msg.tool_calls:
                if tc["name"] == "Read" and tc["id"] in read_ids:
                    read_paths[tc["id"]] = tc.get("args", {}).get("file_path", "")
                if path and tc["id"] in arg_ids and tc["name"] in TRUNCATABLE_TOOLS:
                    marker = arg_offload_marker(path, tc["id"], shell=shell)
                    new_tc = truncate_tool_call(tc, max_length, marker)
                    msg_changed = msg_changed or new_tc is not tc
                    calls.append(new_tc)
                else:
                    calls.append(tc)
            if msg_changed:
                msg = msg.model_copy()
                msg.tool_calls = calls
                changed = True
        elif isinstance(msg, ToolMessage) and msg.tool_call_id in read_paths:
            marker = read_offload_marker(read_paths[msg.tool_call_id])
            if msg.content != marker:
                msg = msg.model_copy()
                msg.content = marker
                changed = True
        out.append(msg)

    return out if changed else messages


def get_thread_id(thread_id: str | None = None) -> str:
    """Short thread id: the one passed, else graph config's, else a session id.

    Manual /compact runs outside the graph, so it passes the id;
    the session fallback is fresh on every call and names no real thread.
    """
    if thread_id:
        return str(thread_id)[:8]
    try:
        config = get_config()
        thread_id = config.get("configurable", {}).get("thread_id")
        if thread_id is not None:
            return str(thread_id)[:8]
    except RuntimeError:
        pass

    return f"session_{uuid.uuid4().hex[:8]}"


# =============================================================================
# Base64 content offloading
# =============================================================================

# Mime type → file extension mapping
MIME_TO_EXT: dict[str, str] = {
    "image/png": "png",
    "image/jpeg": "jpg",
    "image/gif": "gif",
    "image/webp": "webp",
    "application/pdf": "pdf",
}


def extract_base64_info(block: dict) -> tuple[str, str, str] | None:
    """Extract (base64_data, mime_type, label) from a content block.

    Handles every provider format an attachment arrives in: an ``image_url``
    data URI (OpenAI), a ``base64`` key (langchain v1), and a ``source`` object
    (Anthropic native), under either name the block type goes by.

    Returns None if the block doesn't contain base64 data.
    """
    block_type = block.get("type", "")

    # OpenAI-style image_url with data URI
    if block_type == "image_url":
        url = (block.get("image_url") or {}).get("url", "")
        if url.startswith("data:") and ";base64," in url:
            # Parse "data:image/png;base64,<DATA>"
            header, data = url.split(";base64,", 1)
            mime = header.replace("data:", "")
            return data, mime, "image"
        return None

    source = block.get("source") or {}
    if not isinstance(source, dict):
        source = {}
    inline = source.get("data") if source.get("type") == "base64" else None

    # PDF / file upload with inline base64
    if block_type in FILE_BLOCK_TYPES:
        data = block.get("base64") or inline
        if data is None:
            return None
        mime = block.get("mime_type") or source.get("media_type") or "application/pdf"
        fname = block.get("filename", "file")
        return data, mime, f"pdf_{fname}"

    # Anthropic native image block
    if block_type == "image":
        data = block.get("base64") or inline
        if data is not None:
            mime = block.get("mime_type") or source.get("media_type") or "image/png"
            return data, mime, "image"

    return None


def _upload_error(result: Any) -> str | None:
    """Why ``aupload_files`` (one answer per file) did not save, or None."""
    if result is None:
        return "backend returned None"
    answers = result if isinstance(result, list) else [result]
    return next((str(e) for a in answers if (e := getattr(a, "error", None))), None)


async def aoffload_base64_content(
    backend: Any,
    messages: list[AnyMessage],
    *,
    thread_id: str | None = None,
) -> list[AnyMessage]:
    """Offload base64 content blocks to sandbox files, replacing with path references.

    For each message containing base64 content blocks:
    1. Decode the base64 data
    2. Upload to ``.agents/threads/{thread_id}/`` via ``backend.aupload_files``
    3. Replace the block with a text reference to the saved file

    When ``backend`` is None (a build with no sandbox), falls back to
    :func:`strip_base64_from_messages` which replaces base64 with simple
    ``[Image]`` / ``[PDF: name]`` placeholders.

    Args:
        backend: Daytona backend for file uploads, or None.
        messages: Messages potentially containing base64 content blocks.

    Returns:
        New message list with base64 content replaced. Returns the original
        list if no base64 content was found.
    """
    if backend is None:
        return strip_base64_from_messages(messages)

    thread_dir = WorkspaceLayout.thread_subdir(get_thread_id(thread_id))

    result: list[AnyMessage] = []
    changed = False

    for msg in messages:
        content = msg.content
        if not isinstance(content, list):
            result.append(msg)
            continue

        new_blocks: list = []
        msg_changed = False
        # A digest, since ids share their first characters by who made them.
        msg_id = hashlib.sha256((msg.id or uuid.uuid4().hex).encode()).hexdigest()[:16]

        for idx, block in enumerate(content):
            if not isinstance(block, dict):
                new_blocks.append(block)
                continue

            info = extract_base64_info(block)
            if info is None:
                new_blocks.append(block)
                continue

            b64_data, mime_type, label = info
            ext = MIME_TO_EXT.get(mime_type, "bin")
            filename = f"{label}_{msg_id}_{idx}.{ext}"
            path = f"{thread_dir}/{filename}"

            try:
                raw_bytes = base64.b64decode(b64_data)
                upload_result = await backend.aupload_files([(path, raw_bytes)])

                error_msg = _upload_error(upload_result)
                if error_msg is not None:
                    logger.warning(
                        "Failed to offload base64 block %d of message %s: %s",
                        idx,
                        msg_id,
                        error_msg,
                    )
                    # Fall back to simple placeholder
                    if "pdf" in label:
                        new_blocks.append({"type": "text", "text": f"[PDF: {label}]"})
                    else:
                        new_blocks.append({"type": "text", "text": "[Image]"})
                    msg_changed = True
                    continue

                # Success — replace with file path reference
                if ext == "pdf":
                    new_blocks.append(
                        {
                            "type": "text",
                            "text": f"[PDF saved to {path} — use Read to view]",
                        }
                    )
                else:
                    new_blocks.append(
                        {
                            "type": "text",
                            "text": f"[Image saved to {path} — use Read to view]",
                        }
                    )
                msg_changed = True
                logger.debug(
                    "Offloaded base64 block %d of message %s to %s", idx, msg_id, path
                )

            except Exception as e:
                logger.warning(
                    "Exception offloading base64 block %d of message %s: %s",
                    idx,
                    msg_id,
                    e,
                )
                # Fall back to simple placeholder
                if "pdf" in label:
                    new_blocks.append({"type": "text", "text": f"[PDF: {label}]"})
                else:
                    new_blocks.append({"type": "text", "text": "[Image]"})
                msg_changed = True

        if msg_changed:
            copy = msg.model_copy()
            copy.content = new_blocks
            result.append(copy)
            changed = True
        else:
            result.append(msg)

    return result if changed else messages
