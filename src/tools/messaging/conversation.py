"""``send_message`` on a turn in a bot's own conversation, for a bot that
answers in messages.

A message posted here is the call itself: its ``text`` argument, which the
checkpoint and the stream already carry, is what the app draws as one of the
bot's messages, so posting stores nothing of its own and needs no channel
gateway. Reconnect, history, forks and compaction read it where they read any
tool call. The tool checks the text and says it went; the artifact tells the
app a call it already drew as a message was one. Where a channel gateway is
configured the same tool, given a target, sends to a chat app as the
gateway's ``send_message`` does (:mod:`src.tools.messaging.tools`), so the
model has one tool of that name whichever way a message goes.
"""

from typing import Annotated, Any

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolCallId, StructuredTool

from harness.agent.roles import AgentRole
from harness.agent.tools.turn_tool import input_schema
from src.config.settings import channel_gateway_configured
from src.server.contracts.conversation_messages import CONVERSATION_MESSAGE
from src.tools.messaging.tools import (
    FILES_ANYWHERE,
    FILES_FROM_HOME,
    LIST_MESSAGE_TARGETS_DESCRIPTION,
    MAX_FILES,
    MAX_TEXT_CHARS,
    NEW_THREAD_ARG,
    ComputerReach,
    send,
    status_text,
    targets_listing,
    text_too_long,
)

CONVERSATION_DESCRIPTION = (
    "Post a message to the user in this conversation. Each call is one chat "
    "message, shown the moment you send it."
)

CONVERSATION_AND_APPS_DESCRIPTION = """Post a message to the user in this conversation, or with a target send it to a messaging app connected to their account, with files attached if needed. Each post here is one chat message, shown the moment you send it.
A send to an app reaches only the user's own direct messages and the shared chats they allowed. When the user names only an app, send to that app's preferred chat. A target that is only an app name, like `discord`, is the user's direct messages there, the same as `discord:@me`; on Slack with several workspaces, name the team as `slack:<team>`.

Returns:
    The delivery status (sent, partial, failed or unknown), where it went, and each file's outcome.

Tell the user something was sent only when the status is sent. On partial only part went, and the result's message says which."""

_HERE_TEXT_ARG = Annotated[
    str, f"The message, in markdown, up to {MAX_TEXT_CHARS} characters."
]
_HERE_OR_APP_TEXT_ARG = Annotated[
    str,
    f"The message, in markdown, up to {MAX_TEXT_CHARS} characters. May be empty only "
    "when files go to a target.",
]
_HERE_OR_APP_TARGET_ARG = Annotated[
    str | None,
    "An address from list_message_targets, to send to a messaging app instead. Omit "
    "it to post in this conversation. Address a channel or chat, never a thread: where "
    "the chat has threads, this conversation's messages to it go in its thread there "
    "(made on the first send), and the result says where each one landed.",
]
_FILES_NOTE = (
    "Only with a target: a message in this conversation carries text, so link a "
    "file in it instead. "
)


def post_here(text: str, files: list[str] | None = None) -> tuple[str, dict[str, Any] | None]:
    """A message posted in this conversation: what the model reads, and the
    artifact that marks it posted, which a refused one has none of."""
    if any(isinstance(p, str) and p.strip() for p in files or []):
        return status_text(
            "failed",
            "invalid_request",
            "A message in this conversation carries text only, so nothing was sent. "
            "Link a file in the text to share it here, or name a target to attach it "
            "in a messaging app.",
        ), None
    if not (text or "").strip():
        return status_text(
            "failed", "invalid_request", "Nothing to send: pass the message as text."
        ), None
    if len(text) > MAX_TEXT_CHARS:
        return status_text("failed", "invalid_request", text_too_long(text)), None
    # The app draws the call as a message from its arguments; the artifact
    # says it was posted.
    return "status: sent\nto: this conversation", {"type": CONVERSATION_MESSAGE}


def _here_only() -> BaseTool:
    async def send_message(text: _HERE_TEXT_ARG) -> tuple[str, dict[str, Any] | None]:
        return post_here(text)

    return StructuredTool.from_function(
        coroutine=send_message,
        name="send_message",
        args_schema=input_schema("send_message", send_message),
        description=CONVERSATION_DESCRIPTION,
        response_format="content_and_artifact",
    )


def _here_or_app_from_workspace() -> BaseTool:
    async def send_message(
        text: _HERE_OR_APP_TEXT_ARG,
        config: RunnableConfig,
        files: Annotated[
            list[str] | None,
            f"{_FILES_NOTE}Up to {MAX_FILES} workspace file paths to attach, such as "
            "results/report.xlsx. Each file can be up to 20 MB, and a send's files "
            "hold 50 MB in all.",
        ] = None,
        target: _HERE_OR_APP_TARGET_ARG = None,
        new_thread: NEW_THREAD_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
    ) -> tuple[str, dict[str, Any] | None]:
        if not (target or "").strip():
            return post_here(text, files)
        return await send(
            text=text,
            files=files,
            target=target,
            reply=False,
            new_thread=new_thread,
            files_workspace_id=None,
            config=config,
            tool_call_id=tool_call_id,
        )

    return StructuredTool.from_function(
        coroutine=send_message,
        name="send_message",
        args_schema=input_schema("send_message", send_message),
        description=CONVERSATION_AND_APPS_DESCRIPTION,
        response_format="content_and_artifact",
    )


def _here_or_app_from_home(computers: ComputerReach | None) -> BaseTool:
    async def send_message(
        text: _HERE_OR_APP_TEXT_ARG,
        config: RunnableConfig,
        files: Annotated[
            list[str] | None,
            _FILES_NOTE + (FILES_ANYWHERE if computers is not None else FILES_FROM_HOME),
        ] = None,
        workspace_id: Annotated[
            str | None,
            "The id of the workspace the files are in, from `la workspaces list`, when they "
            "are not in Home. Omit it for Home's files.",
        ] = None,
        target: _HERE_OR_APP_TARGET_ARG = None,
        new_thread: NEW_THREAD_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
    ) -> tuple[str, dict[str, Any] | None]:
        if not (target or "").strip():
            return post_here(text, files)
        return await send(
            text=text,
            files=files,
            target=target,
            reply=False,
            new_thread=new_thread,
            files_workspace_id=workspace_id,
            config=config,
            tool_call_id=tool_call_id,
            computers=computers,
        )

    return StructuredTool.from_function(
        coroutine=send_message,
        name="send_message",
        args_schema=input_schema("send_message", send_message),
        description=CONVERSATION_AND_APPS_DESCRIPTION,
        response_format="content_and_artifact",
    )


async def _list_targets_from_here(config: RunnableConfig) -> str:
    return await targets_listing(config, here=True)


_LIST_TARGETS_FROM_HERE = StructuredTool.from_function(
    coroutine=_list_targets_from_here,
    name="list_message_targets",
    description=LIST_MESSAGE_TARGETS_DESCRIPTION,
)


def build_conversation_tools(
    role: AgentRole, *, computers: ComputerReach | None = None, apps: bool
) -> tuple[list[BaseTool], tuple[str, ...]]:
    """``send_message`` for a turn in a bot's own conversation, which posts
    there, and the names of the tools that need no computer. Where the turn
    may reach the sender's chat apps (``apps``) and a gateway is configured,
    it also takes a target and attaches files, and ``list_message_targets``,
    which asks only the gateway, comes with it."""
    if not (apps and channel_gateway_configured()):
        return [_here_only()], ("send_message",)
    if role == "chief_of_staff":
        send = _here_or_app_from_home(computers)
    else:
        send = _here_or_app_from_workspace()
    return [send, _LIST_TARGETS_FROM_HERE], ("list_message_targets",)
