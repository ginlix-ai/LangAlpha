"""A single streamed Responses request over a pooled SSH channel."""

import asyncio
import json
import logging
import shlex
from contextlib import AsyncExitStack, suppress

import httpx2

from src.llms.codex_wire import CODEX_API, LIMIT_HEADERS, REQUEST_HEADERS

from src.llms.error_classification import UnfinishedReplyError
from src.llms.llm import STREAM_CHUNK_TIMEOUT_S

from src.server.services.policy import PolicyDenied

from . import Selection, channel, command, observe_plan

logger = logging.getLogger(__name__)


async def _stop(process):
    # Closing a channel alone can still deliver its buffered request to a
    # runner waiting for the sign-in lock. Signal the exec'd runner first.
    try:
        if process.exit_status is None:
            with suppress(Exception):
                process.terminate()
                async with asyncio.timeout(1):
                    await process.wait_closed()
            if process.exit_status is None:
                with suppress(Exception):
                    process.kill()
    finally:
        process.close()


class _Body(httpx2.AsyncByteStream):
    def __init__(self, stack, process):
        self.stack = stack
        self.process = process

    async def __aiter__(self):
        try:
            while True:
                async with asyncio.timeout(STREAM_CHUNK_TIMEOUT_S):
                    chunk = await self.process.stdout.read(65536)
                if not chunk:
                    break
                yield chunk
            async with asyncio.timeout(10):
                await self.process.wait_closed()
            if self.process.exit_status != 0:
                raise UnfinishedReplyError(
                    "The ChatGPT computer disconnected during the response."
                )
        except UnfinishedReplyError:
            raise
        except Exception as exc:
            raise UnfinishedReplyError(
                "The ChatGPT computer interrupted the response."
            ) from exc
        finally:
            await self.aclose()

    async def aclose(self):
        await self.stack.aclose()


class RelayTransport(httpx2.AsyncBaseTransport, httpx2.BaseTransport):
    def __init__(self, user_id: str, selection: Selection):
        self.user_id = user_id
        self.selection = selection

    def handle_request(self, request):
        raise RuntimeError(
            "ChatGPT on a connected computer requires asynchronous streaming."
        )

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        codex = self.selection.method == "codex"
        endpoint = CODEX_API if codex else "https://api.openai.com/v1"
        if request.method != "POST" or str(request.url) != endpoint + "/responses":
            raise ValueError("Only Responses requests can use the ChatGPT computer.")
        async with AsyncExitStack() as stack:
            try:
                async with asyncio.timeout(STREAM_CHUNK_TIMEOUT_S):
                    link, computer = await stack.enter_async_context(
                        channel(self.user_id, self.selection.computer_id)
                    )
                    hold = await stack.enter_async_context(link.cli_hold(30))
                    script = command(
                        computer,
                        self.selection.method,
                        "responses",
                        self.selection.account_id,
                    )
                    process = await hold.start(
                        "exec bash --noprofile --norc -c " + shlex.quote(script)
                    )
                    stack.push_async_callback(_stop, process)
                    if codex:
                        fields = {
                            k: request.headers[k]
                            for k in REQUEST_HEADERS
                            if k in request.headers
                        }
                        process.stdin.write(json.dumps(fields).encode() + b"\n")
                    process.stdin.write(await request.aread())
                    await process.stdin.drain()
                    process.stdin.write_eof()
                    line = await process.stdout.readline()
                    limits = {}
                    if codex:
                        status, metadata = json.loads(line)
                        limits = {
                            k: metadata[k] for k in LIMIT_HEADERS if k in metadata
                        }
                    else:
                        status = int(line)
                    if not 200 <= status <= 599:
                        raise ValueError("Invalid status on the ChatGPT computer")
            except Exception as exc:
                if isinstance(exc, PolicyDenied):
                    return httpx2.Response(
                        403,
                        json={
                            "error": {
                                "code": "chatgpt_computer_policy",
                                "message": "Your account policy does not allow this computer.",
                            }
                        },
                    )
                logger.warning("ChatGPT computer unavailable (%s)", type(exc).__name__)
                return httpx2.Response(
                    422,
                    json={
                        "error": {
                            "code": "chatgpt_computer_unavailable",
                            "message": "Check the selected ChatGPT computer and its sign-in in Model settings.",
                        }
                    },
                )
            # A refusal here belongs to the computer, never to the server's saved token.
            if status == 401:
                return httpx2.Response(
                    403,
                    json={
                        "error": {
                            "code": "chatgpt_computer_login",
                            "message": "Sign in to ChatGPT again on the selected computer.",
                        }
                    },
                )
            plan = limits.get("x-codex-plan-type")
            if plan and plan != self.selection.plan_type:
                # Cache maintenance must not turn an accepted request into a retry.
                try:
                    await observe_plan(self.user_id, self.selection, plan)
                except Exception:
                    logger.warning("Could not update the ChatGPT plan")
            return httpx2.Response(
                status,
                headers={
                    **limits,
                    "content-type": "text/event-stream"
                    if status == 200
                    else "application/json",
                },
                stream=_Body(stack.pop_all(), process),
            )
