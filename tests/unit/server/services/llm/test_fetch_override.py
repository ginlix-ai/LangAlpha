"""
Tests for apply_fetch_override in src/server/services/llm/config.py: how a
resolved config hands its fetch model and client to WebFetch.
"""

from unittest.mock import MagicMock

from harness.config import LLMConfig

# ---------------------------------------------------------------------------
# apply_fetch_override: the context-var contract
#
# These tests assert the actual ContextVar state transitions. Each case is
# isolated in its own copy_context().run() so no override leaks into other
# tests or the module-global vars.
# ---------------------------------------------------------------------------


class TestApplyFetchOverrideContextVars:
    """Contract tests using real ContextVars (no mocking of the vars themselves).

    Isolation: every case runs inside ``contextvars.copy_context().run(...)``
    so the process-global vars are untouched outside each sub-run.
    """

    def _run_and_capture(self, config):
        """Run apply_fetch_override in an isolated context; return snapshot."""
        import contextvars
        from src.server.services.llm.config import apply_fetch_override
        from src.tools.web.fetch import fetch_model_override, fetch_llm_client_override

        results = {}

        def _inner():
            apply_fetch_override(config)
            results["model"] = fetch_model_override.get()
            results["client"] = fetch_llm_client_override.get()

        contextvars.copy_context().run(_inner)
        return results

    def test_credentialed_user_sets_both_vars(self):
        """Credentialed (BYOK/OAuth) path: subsidiary_llm_clients['fetch'] is
        pre-populated by resolve_llm_config — apply_fetch_override must forward
        it verbatim into fetch_llm_client_override (fetch.py copies at use time).
        """
        fake_client = MagicMock(name="byok-fetch-client")
        config = MagicMock()
        config.llm = LLMConfig(name="main-model", fetch="claude-haiku-4-5")
        config.subsidiary_llm_clients = {"fetch": fake_client}

        snap = self._run_and_capture(config)

        assert snap["model"] == "claude-haiku-4-5"
        assert snap["client"] is fake_client

    def test_platform_user_leaves_client_var_unset(self):
        """Platform/system path: no entry in subsidiary_llm_clients → the
        client context var must remain None so fetch.py uses LLM(model).get_llm().
        """
        config = MagicMock()
        config.llm = LLMConfig(name="main-model", fetch="claude-haiku-4-5")
        config.subsidiary_llm_clients = {}  # platform user — nothing materialized

        snap = self._run_and_capture(config)

        assert snap["model"] == "claude-haiku-4-5"
        assert snap["client"] is None  # default — fetch.py takes the platform path

    def test_blank_fetch_forwards_background_role_client(self):
        """A blank fetch means the background model, and role_registry resolves a
        client for it. That client must reach web_fetch, or an OAuth user's
        extraction goes out on a server key it does not have.
        """
        fake_client = MagicMock(name="oauth-fetch-client")
        config = MagicMock()
        config.llm = LLMConfig(name="main-model", fetch=None, background="gpt-6.2-sol-oauth")
        config.subsidiary_llm_clients = {"fetch": fake_client}

        snap = self._run_and_capture(config)

        assert snap["model"] == "gpt-6.2-sol-oauth"
        assert snap["client"] is fake_client

    def test_no_fetch_or_background_leaves_both_vars_unset(self):
        config = MagicMock()
        config.llm = LLMConfig(name="main-model", fetch=None, background=None)
        config.subsidiary_llm_clients = {}

        snap = self._run_and_capture(config)

        assert snap["model"] is None   # ContextVar default
        assert snap["client"] is None  # ContextVar default
