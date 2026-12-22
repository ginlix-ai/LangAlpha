"""ChatAnthropic for a Claude subscription, which signs in with an OAuth token."""

from typing import ClassVar

from langchain_anthropic import ChatAnthropic
from langchain_core.language_models import LanguageModelInput

from src.llms.cache_markers import with_ttl

# Required by Anthropic's API for OAuth subscription tokens to access Sonnet/Opus.
_CLAUDE_CODE_IDENTITY = "You are Claude Code, Anthropic's official CLI for Claude."


class ChatAnthropicOAuth(ChatAnthropic):
    """ChatAnthropic for a Claude subscription's OAuth token.

    Built with ``auth_token``, which goes out as ``Authorization: Bearer``. Each
    request leads with the Claude Code identity, required for Sonnet and Opus
    access. The clients are the parent's own: langchain-anthropic stops
    refusing a cut stream for a subclass that overrides how they are built.
    """

    #: How long every cache entry this client writes lives. A subscription's
    #: turns are paced by a person, and a 5-minute entry has usually expired by
    #: the next message, so the whole prefix is written again each time; an
    #: hour keeps it.
    cache_ttl: ClassVar[str] = "1h"

    def _get_request_payload(
        self,
        input_: LanguageModelInput,
        *,
        stop: list[str] | None = None,
        **kwargs: dict,
    ) -> dict:
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        # Prepend Claude Code identity — required for Sonnet/Opus with OAuth tokens.
        system = payload.get("system")
        identity_block = {"type": "text", "text": _CLAUDE_CODE_IDENTITY}
        if isinstance(system, list):
            payload["system"] = [identity_block, *system]
        elif isinstance(system, str) and system:
            payload["system"] = [identity_block, {"type": "text", "text": system}]
        else:
            payload["system"] = [identity_block]
        return with_ttl(payload, self.cache_ttl)
