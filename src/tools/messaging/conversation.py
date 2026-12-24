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
model has one tool of that name whichever way a message goes. A bot seated
on a shared workspace may also target ``group:<handle>``, a group chat its
seat covers (:mod:`src.tools.messaging.group_chat`). A message may quote
another of the conversation or group chat it goes to, by its id
(:mod:`src.server.contracts.message_refs`). Where it can reach people is
``la message targets`` (:mod:`src.server.services.message_targets`).
"""

import logging
from collections.abc import Awaitable, Callable
from typing import Annotated, Any, Optional

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolCallId, StructuredTool
from langgraph.prebuilt import InjectedState
from pydantic import BeforeValidator

from harness.agent.roles import AgentRole
from harness.agent.wire import ENDS_TURN
from harness.agent.tools.turn_tool import input_schema
from src.config.product import get_product
from src.config.settings import channel_gateway_configured
from src.server.contracts.conversation_messages import CONVERSATION_MESSAGE
from src.server.contracts.group_chat import (
    GROUP_CHAT,
    GROUP_PREFIX,
    GroupBot,
    group_ref,
    is_group_address,
)
from src.server.contracts.message_refs import NotQuotable, OwnChat, split_ref
from src.tools.messaging.group_chat import (
    call_key,
    not_a_group,
    post_to_group,
)
from src.tools.messaging.tools import (
    FILES_ANYWHERE,
    FILES_FROM_HOME,
    MAX_FILES,
    MAX_TEXT_CHARS,
    MESSAGE_DELIVERY,
    NEW_THREAD_ARG,
    ComputerReach,
    send,
    status_text,
    text_too_long,
)

CONVERSATION_DESCRIPTION = (
    "Post a message to the user in this conversation. Each call is one chat "
    "message, shown the moment you send it."
)

CONVERSATION_AND_APPS_DESCRIPTION = """Post a message to the user in this conversation, or with a target send it to a messaging app connected to their account, with files attached if needed. Each post here is one chat message, shown the moment you send it.
A send to an app reaches only the user's own direct messages and the shared chats they allowed. When the user names only an app, send to the chat `la message targets` marks preferred for it. A target that is only an app name, like `discord`, is the user's direct messages there, the same as `discord:@me`.

Returns:
    The delivery status: sent, partial, failed or unknown.

Tell the user something was sent only when the status is sent."""

logger = logging.getLogger(__name__)

_IN_AN_APP = "in a messaging app"
_IN_A_GROUP = f"in a {GROUP_CHAT}"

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
    "An address from `la message targets`, to send to a messaging app instead. Omit "
    "it to post in this conversation. Address a channel or chat, never a thread: where "
    "the chat has threads, this conversation's messages to it go in its thread there "
    "(made on the first send), and the result says where each one landed.",
]
# The same, for a bot seated on a shared workspace: a group chat its seat
# covers is an address too.
_HERE_APP_OR_GROUP_TARGET_ARG = Annotated[
    str | None,
    f"An address from `la message targets`: a messaging app's, or a {GROUP_CHAT}'s "
    f"`{GROUP_PREFIX}<handle>` (add `#<number>` to comment on that message). Omit it to "
    "post in this conversation. Address an app's channel or chat, never a thread there: where "
    "the chat has threads, this conversation's messages to it go in its thread there "
    "(made on the first send), and the result says where each one landed.",
]

CONVERSATION_OR_GROUP_DESCRIPTION = (
    "Post a message to the user in this conversation, or with a target post it in a "
    f"{GROUP_CHAT} `la message targets` lists, with files attached if needed. Each call is one "
    "chat message, shown the moment you send it."
)
#: The apps' description, for a bot that may post in group chats too.
CONVERSATION_APPS_OR_GROUP_DESCRIPTION = CONVERSATION_AND_APPS_DESCRIPTION.replace(
    "a messaging app connected to their account,",
    f"a messaging app connected to their account or a {GROUP_CHAT} `la message targets` lists,",
    1,
)
_GROUP_TARGET_ARG = Annotated[
    str | None,
    f"`{GROUP_PREFIX}<handle>`, a {GROUP_CHAT}'s address from `la message targets`; add "
    "`#<number>` to comment on that message. Omit it to post in this conversation.",
]

def _quote_arg(where: str) -> Any:
    # A bare number is a message of the chat the send goes to, and some
    # models pass one as a number.
    return Annotated[
        str | None,
        BeforeValidator(lambda v: str(v) if isinstance(v, int) else v),
        f"The id of a message {where}, such as tsmc-capex-4248#12, to show quoted above yours. "
        "Quote the message you are answering or talking about whenever it is not the newest one "
        "there.",
    ]


_QUOTE_HERE_ARG = _quote_arg("in this conversation")
_QUOTE_ARG = _quote_arg(f"in the conversation or {GROUP_CHAT} you are sending to")

_FILES_NOTE = (
    "Only with a target: a message in this conversation carries text, so link a "
    "file in it instead. "
)
_WORKSPACE_FILES_ARG = Annotated[
    list[str] | None,
    f"{_FILES_NOTE}Up to {MAX_FILES} workspace file paths to attach, such as "
    "results/report.xlsx. Each file can be up to 20 MB, and a send's files "
    "hold 50 MB in all.",
]


_FINAL_ARG = Annotated[
    bool,
    "Set on the message that finishes your reply: the turn ends after this step, and "
    "nothing runs after it. A send that fails does not end it.",
]


def _ending(final: bool, sent: tuple[str, dict[str, Any] | None]) -> tuple[str, dict[str, Any] | None]:
    """``sent`` marked as ending the turn when ``final`` asked for it and the
    message went: a refused post has no artifact, and a chat app's delivery
    says how it went."""
    text, artifact = sent
    if not final or artifact is None:
        return sent
    if artifact.get("type") == MESSAGE_DELIVERY and artifact.get("status") != "sent":
        return sent
    return text, {**artifact, ENDS_TURN: True}


async def post_here(
    chat: OwnChat,
    text: str,
    files: list[str] | None = None,
    *,
    key: str | None,
    quote: str | None = None,
    elsewhere: str = _IN_AN_APP,
) -> tuple[str, dict[str, Any] | None]:
    """A message posted in ``chat``, the bot's own: what the model reads, and
    the artifact that marks it posted, which a refused one has none of.
    ``key`` names the call, by which the message keeps the id it is given
    here; ``quote`` is the id of the message to show above it; ``elsewhere``
    is where a target of this tool takes files."""
    from src.server.services.bots.own_chat import post

    if any(isinstance(p, str) and p.strip() for p in files or []):
        return status_text(
            "failed",
            "invalid_request",
            "A message in this conversation carries text only, so nothing was sent. "
            "Link a file in the text to share it here, or name a target to attach it "
            f"{elsewhere}.",
        ), None
    if not (text or "").strip():
        return status_text(
            "failed", "invalid_request", "Nothing to send: pass the message as text."
        ), None
    if len(text) > MAX_TEXT_CHARS:
        return status_text("failed", "invalid_request", text_too_long(text)), None
    try:
        number, quoted = await post(chat, key, text, quote)
    except NotQuotable as e:
        return status_text("failed", "invalid_request", str(e)), None
    except Exception:
        logger.warning("[messaging] a quote could not be read", exc_info=True)
        return status_text(
            "failed",
            "unavailable",
            "The quoted message could not be read just now, so nothing was sent. "
            "Send it again, or without quote.",
        ), None
    # The app draws the call as a message from its arguments; the artifact
    # says it was posted, as which message, and what it quotes.
    posted: dict[str, Any] = {"type": CONVERSATION_MESSAGE}
    if number is None:
        return "status: sent\nto: this conversation", posted
    posted["number"] = number
    if quoted:
        posted["quote"] = quoted.artifact()
    return f"status: sent\nto: this conversation, as {chat.ref(number)}", posted


#: A send to a chat app: ``(text, files, target, new_thread)``.
_AppSend = Callable[[str, Any, str, bool], Awaitable[tuple[str, dict[str, Any] | None]]]


async def _route(
    chat: OwnChat,
    text: str,
    files: list[str] | None,
    target: str | None,
    quote: str | None,
    *,
    key: str | None,
    bot: GroupBot | None = None,
    app: _AppSend | None = None,
    new_thread: bool = False,
    files_workspace_id: str | None = None,
) -> tuple[str, dict[str, Any] | None]:
    """One ``send_message`` call, sent where its target says: with none in
    this conversation, with a group chat's address there as ``bot``, with any
    other to a chat app through ``app``. A tool that lacks ``bot`` or ``app``
    has no such target."""
    if not (target or "").strip():
        return await post_here(
            chat, text, files, key=key, quote=quote, elsewhere=_IN_AN_APP if app else _IN_A_GROUP
        )
    if is_group_address(target) and _is_this_chat(chat, target):
        return status_text(
            "failed",
            "invalid_request",
            f'"{chat.handle}" is this conversation, your {get_product().name} DM with the user, '
            f"not a {GROUP_CHAT}. Omit target to post here.",
        ), None
    if bot and is_group_address(target):
        return await post_to_group(
            bot, target, text, files, key, quote=quote, files_workspace_id=files_workspace_id
        )
    if app is None:
        return not_a_group()
    if quote:
        return status_text(
            "failed",
            "invalid_request",
            "quote works in this conversation and in group chats, not in a messaging app, "
            "so nothing was sent. Send it without quote.",
        ), None
    return await app(text, files, target, new_thread)


def _is_this_chat(chat: OwnChat, target: str) -> bool:
    """Whether a group address names this chat by its handle, which is no
    group chat's: the bot read it in this chat's message ids."""
    handle, _ = split_ref(group_ref(target))
    return bool(chat.handle) and handle.lower() == chat.handle.lower()


def _tool(send_message: Any, description: str) -> BaseTool:
    return StructuredTool.from_function(
        coroutine=send_message,
        name="send_message",
        args_schema=input_schema("send_message", send_message),
        description=description,
        response_format="content_and_artifact",
    )


def _here_only(chat: OwnChat) -> BaseTool:
    async def send_message(
        text: _HERE_TEXT_ARG,
        config: RunnableConfig,
        quote: _QUOTE_HERE_ARG = None,
        final: _FINAL_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
        state: Annotated[Optional[dict], InjectedState] = None,
    ) -> tuple[str, dict[str, Any] | None]:
        return _ending(
            final, await post_here(chat, text, key=call_key(config, state, tool_call_id), quote=quote)
        )

    return _tool(send_message, CONVERSATION_DESCRIPTION)


def _here_or_group(bot: GroupBot, chat: OwnChat) -> BaseTool:
    async def send_message(
        text: _HERE_OR_APP_TEXT_ARG,
        config: RunnableConfig,
        files: _WORKSPACE_FILES_ARG = None,
        target: _GROUP_TARGET_ARG = None,
        quote: _QUOTE_ARG = None,
        final: _FINAL_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
        state: Annotated[Optional[dict], InjectedState] = None,
    ) -> tuple[str, dict[str, Any] | None]:
        key = call_key(config, state, tool_call_id)
        return _ending(final, await _route(chat, text, files, target, quote, key=key, bot=bot))

    return _tool(send_message, CONVERSATION_OR_GROUP_DESCRIPTION)


def _here_or_app_from_workspace(bot: GroupBot | None, chat: OwnChat) -> BaseTool:
    target_arg = _HERE_APP_OR_GROUP_TARGET_ARG if bot else _HERE_OR_APP_TARGET_ARG
    quote_arg = _QUOTE_ARG if bot else _QUOTE_HERE_ARG

    async def send_message(
        text: _HERE_OR_APP_TEXT_ARG,
        config: RunnableConfig,
        files: _WORKSPACE_FILES_ARG = None,
        target: target_arg = None,
        quote: quote_arg = None,
        new_thread: NEW_THREAD_ARG = False,
        final: _FINAL_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
        state: Annotated[Optional[dict], InjectedState] = None,
    ) -> tuple[str, dict[str, Any] | None]:
        async def app(text, files, target, new_thread):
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

        key = call_key(config, state, tool_call_id)
        return _ending(
            final,
            await _route(
                chat, text, files, target, quote, key=key, bot=bot, app=app, new_thread=new_thread
            ),
        )

    return _tool(
        send_message,
        CONVERSATION_APPS_OR_GROUP_DESCRIPTION if bot else CONVERSATION_AND_APPS_DESCRIPTION,
    )


def _here_or_app_from_home(
    computers: ComputerReach | None, bot: GroupBot | None, chat: OwnChat
) -> BaseTool:
    target_arg = _HERE_APP_OR_GROUP_TARGET_ARG if bot else _HERE_OR_APP_TARGET_ARG
    quote_arg = _QUOTE_ARG if bot else _QUOTE_HERE_ARG
    only_home = f" A {GROUP_CHAT} takes only files in Home." if bot else ""

    async def send_message(
        text: _HERE_OR_APP_TEXT_ARG,
        config: RunnableConfig,
        files: Annotated[
            list[str] | None,
            _FILES_NOTE + (FILES_ANYWHERE if computers is not None else FILES_FROM_HOME) + only_home,
        ] = None,
        workspace_id: Annotated[
            str | None,
            "The id of the workspace the files are in, from `la workspaces list`, when they "
            "are not in Home. Omit it for Home's files.",
        ] = None,
        target: target_arg = None,
        quote: quote_arg = None,
        new_thread: NEW_THREAD_ARG = False,
        final: _FINAL_ARG = False,
        tool_call_id: Annotated[str, InjectedToolCallId] = "",
        state: Annotated[Optional[dict], InjectedState] = None,
    ) -> tuple[str, dict[str, Any] | None]:
        async def app(text, files, target, new_thread):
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

        key = call_key(config, state, tool_call_id)
        return _ending(
            final,
            await _route(
                chat,
                text,
                files,
                target,
                quote,
                key=key,
                bot=bot,
                app=app,
                new_thread=new_thread,
                files_workspace_id=workspace_id,
            ),
        )

    return _tool(
        send_message,
        CONVERSATION_APPS_OR_GROUP_DESCRIPTION if bot else CONVERSATION_AND_APPS_DESCRIPTION,
    )


def build_conversation_tools(
    role: AgentRole,
    chat: OwnChat,
    *,
    computers: ComputerReach | None = None,
    apps: bool,
    group_bot: GroupBot | None = None,
) -> tuple[list[BaseTool], tuple[str, ...]]:
    """``send_message`` for a turn in a bot's own conversation ``chat``,
    which posts there, numbers what it posts and quotes the chat's messages,
    and the names of the tools that need no computer. Where the turn
    may reach the sender's chat apps (``apps``) and a gateway is configured,
    it also takes a target and attaches files from the computer, so it then
    needs one. With ``group_bot`` (a bot seated on a shared workspace, which
    it posts as) a target may also be ``group:<handle>``."""
    if not (apps and channel_gateway_configured()):
        if group_bot:
            return [_here_or_group(group_bot, chat)], ("send_message",)
        return [_here_only(chat)], ("send_message",)
    if role == "chief_of_staff":
        send = _here_or_app_from_home(computers, group_bot, chat)
    else:
        send = _here_or_app_from_workspace(group_bot, chat)
    return [send], ()
