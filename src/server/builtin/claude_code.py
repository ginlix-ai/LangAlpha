"""Claude Code: its setup token and readiness, and running it on the user's
own computers."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.claude_code import router as claude_code_router
    from src.server.app.claude_code_computers import router as claude_code_computers_router

    return HttpPart(
        routers=(
            claude_code_router,  # /api/v1/claude-code/* - Claude Code setup token and readiness
            claude_code_computers_router,  # /api/v1/claude-code/computers/* - Claude Code on own computers
        ),
    )


PACK = Pack(name="server.claude_code", server=ServerPart(http=_http))
