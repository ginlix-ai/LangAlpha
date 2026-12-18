"""Firecrawl's terms stand before a user's account is created.

Firecrawl for Platforms requires the user be put Firecrawl's Terms of Service
before ``POST /partner/v1/accounts``; an account used to be created on the
user's first relay call with nothing asked. Now the relay only asks, and the
user's accept creates the account, which is the only record kept.
"""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import contextmanager, nullcontext
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import firecrawl_accounts, vendor_terms
from src.server.services.egress.builtin_parts import Caller
from src.server.services.egress.errors import AccountUnavailable, RelayError, RelayRejection
from tests.unit.server.vendor_terms_fakes import FakeRedis, fake_cache

USER = "user-terms"


@contextmanager
def _firecrawl(partner: AsyncMock, published: list[dict]):
    """Per-user accounts on, with an in-memory account table and pending set."""
    redis = FakeRedis()
    stored: dict[str, str] = {}

    async def get_account_key(user_id):
        return stored.get(user_id)

    async def save_account(user_id, *, api_key, **_):
        stored[user_id] = api_key
        return api_key

    async def publish(user_id, event):
        published.append(event)

    with (
        patch.object(firecrawl_accounts, "try_own_session_lock", lambda key: nullcontext(True)),
        patch.object(firecrawl_accounts.env, "FIRECRAWL_ACCOUNT_EMAIL_DOMAIN", None),
        patch.object(firecrawl_accounts.env, "FIRECRAWL_PLATFORM_KEY", "pk"),
        patch.object(firecrawl_accounts.db, "get_account_key", get_account_key),
        patch.object(firecrawl_accounts.db, "save_account", save_account),
        patch.object(firecrawl_accounts, "_remembered_refusal", AsyncMock(return_value=None)),
        patch.object(firecrawl_accounts, "_remember_refusal", AsyncMock()),
        patch.object(firecrawl_accounts, "_require_credits", AsyncMock()),
        patch.object(firecrawl_accounts, "_partner_post", partner),
        patch.object(vendor_terms, "get_cache_client", fake_cache(redis)),
        patch.object(vendor_terms, "publish_user_event", publish),
    ):
        yield stored


def _server():
    from src.server.services.egress import credentials
    from src.server.services.egress.builtin_parts import credential_kinds

    from harness.config.core import MCPServerConfig

    return credentials.PlatformServer(
        config=MCPServerConfig(
            name="firecrawl",
            transport="http",
            url="https://mcp.firecrawl.dev/v2/mcp",
            headers={"Authorization": "Bearer ${FIRECRAWL_API_KEY}"},
            auth="firecrawl_account",
        ),
        kind=credential_kinds()["firecrawl_account"],
    )


#: Who the relay asks the credential for.
CALLER = Caller(user_id=USER, computer_id=None, server_name="firecrawl", tool_name=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("domain", "identity"),
    [
        (None, {"externalUserId": hashlib.sha256(USER.encode()).hexdigest()}),
        ("example.com", {"email": f"{USER}@example.com"}),
    ],
)
async def test_the_relay_asks_and_the_accept_creates_the_account(domain, identity, monkeypatch):
    from src.server.services.egress import credentials

    published: list[dict] = []
    partner = AsyncMock(return_value={"apiKey": "fc-new"})
    with _firecrawl(partner, published) as stored:
        monkeypatch.setattr(firecrawl_accounts.env, "FIRECRAWL_ACCOUNT_EMAIL_DOMAIN", domain)
        server = _server()
        for _ in range(2):
            with pytest.raises(RelayRejection) as refused:
                await credentials._platform_credential(CALLER, server)
            assert refused.value.status == 403
            assert refused.value.code is RelayError.TERMS_REQUIRED
            assert refused.value.detail == "the user has not accepted Firecrawl's Terms of Service"
        partner.assert_not_awaited()
        firecrawl_accounts._remember_refusal.assert_not_awaited()
        # Asked once, however often the agent retries, and still the first ask.
        assert published == [{"type": "vendor_terms", "vendors": ["firecrawl"]}]
        first = await vendor_terms.pending(USER)
        assert [p["vendor"] for p in first] == ["firecrawl"]
        with pytest.raises(RelayRejection):
            await credentials._platform_credential(CALLER, server)
        assert await vendor_terms.pending(USER) == first

        assert await vendor_terms.accept(USER, "firecrawl") == {"vendor": "firecrawl"}
        partner.assert_awaited_once_with("/partner/v1/accounts", identity)
        assert stored == {USER: "fc-new"}
        assert await vendor_terms.pending(USER) == []
        assert published[-1] == {"type": "vendor_terms", "vendors": ["firecrawl"]}

        # A second accept (another tab) finds the account and asks no one.
        assert await vendor_terms.accept(USER, "firecrawl") == {"vendor": "firecrawl"}
        partner.assert_awaited_once()
        assert (await credentials._platform_credential(CALLER, server)).headers == {
            "authorization": "Bearer fc-new",
            "user-agent": "LangAlpha",
        }


@pytest.mark.asyncio
async def test_a_failed_accept_leaves_the_ask_pending():
    published: list[dict] = []
    partner = AsyncMock(side_effect=AccountUnavailable("cap_reached", "Firecrawl refused"))
    with _firecrawl(partner, published) as stored:
        with pytest.raises(AccountUnavailable):
            await firecrawl_accounts.firecrawl_key_for(USER)
        with pytest.raises(AccountUnavailable) as refused:
            await vendor_terms.accept(USER, "firecrawl")
        assert refused.value.code == "cap_reached"
        firecrawl_accounts._remember_refusal.assert_awaited_once()
        assert stored == {}
        assert [p["vendor"] for p in await vendor_terms.pending(USER)] == ["firecrawl"]
        assert published == [{"type": "vendor_terms", "vendors": ["firecrawl"]}]


@pytest.mark.asyncio
async def test_a_stored_key_and_a_shared_key_ask_nothing():
    ask = AsyncMock(side_effect=AccountUnavailable("terms_required", "no"))
    partner = AsyncMock()
    with (
        patch.object(vendor_terms, "ask", ask),
        patch.object(firecrawl_accounts, "_partner_post", partner),
    ):
        with (
            patch.object(firecrawl_accounts.env, "FIRECRAWL_PLATFORM_KEY", "pk"),
            patch.object(firecrawl_accounts.db, "get_account_key", AsyncMock(return_value="fc-old")),
        ):
            assert await firecrawl_accounts.firecrawl_key_for(USER) == "fc-old"
            await firecrawl_accounts.provision_firecrawl_account(USER)
        with (
            patch.object(firecrawl_accounts.env, "FIRECRAWL_PLATFORM_KEY", ""),
            patch.dict("os.environ", {"FIRECRAWL_API_KEY": "fc-shared"}),
        ):
            assert await firecrawl_accounts.firecrawl_key_for(USER) == "fc-shared"
            await firecrawl_accounts.provision_firecrawl_account(USER)
    ask.assert_not_awaited()
    partner.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_accept_during_the_admission_is_not_asked_again():
    """A relay call that read no account, then waited on its admission while
    the user accepted, put the cleared ask back and the dialog reopened."""
    published: list[dict] = []
    with _firecrawl(AsyncMock(), published) as stored:
        with pytest.raises(AccountUnavailable):
            await firecrawl_accounts.firecrawl_key_for(USER)

        async def accept_meanwhile(user_id):
            # What an accept does: the account, then the ask cleared.
            stored[USER] = "fc-new"
            await vendor_terms._clear(USER, "firecrawl")

        with patch.object(firecrawl_accounts, "_require_credits", accept_meanwhile):
            assert await firecrawl_accounts.firecrawl_key_for(USER) == "fc-new"
        assert stored == {USER: "fc-new"}
        assert await vendor_terms.pending(USER) == []


@pytest.mark.asyncio
async def test_an_accept_between_the_last_read_and_the_ask_leaves_no_ask():
    """An accept that cleared the ask after the relay's last read of the
    account, and before its ask was written, had the ask put back over an
    account that existed, and every open app asked again for up to an hour."""
    from tests.unit.server.vendor_terms_fakes import _Pipe

    published: list[dict] = []
    with _firecrawl(AsyncMock(), published) as stored:
        execute = _Pipe.execute

        async def accept_then_execute(pipe):
            # What an accept does, landing just before the ask is written:
            # the account, then the ask cleared.
            stored[USER] = "fc-new"
            await vendor_terms._clear(USER, "firecrawl")
            return await execute(pipe)

        with patch.object(_Pipe, "execute", accept_then_execute):
            assert await firecrawl_accounts.firecrawl_key_for(USER) == "fc-new"
        assert await vendor_terms.pending(USER) == []
        assert published == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spendable", "rate", "refused"),
    [
        (3.0, 1.0, True),
        (4.0, 1.0, False),
        (None, 1.0, False),
        # The cheapest call costs 2 at a discount and 6 at a markup: the
        # rate the platform returned decides, not the list price.
        (3.0, 0.5, False),
        (5.0, 1.5, True),
        (6.0, 1.5, False),
    ],
)
async def test_an_account_needs_a_balance_that_covers_the_cheapest_call(
    spendable, rate, refused
):
    """Any positive balance passed, so a user short of one call's price had
    an account created and the very call that asked for it refused; and the
    cheapest call was priced at the list price, whatever rate the user's
    calls are charged at."""
    from src.server.services.egress.paid_balance import Balance

    with (
        patch(
            "src.server.services.egress.paid_balance.read_balance",
            AsyncMock(return_value=Balance(spendable, rate=rate)),
        ),
        patch("src.server.services.metered_charges.user_credits", lambda meter, units: 4.0),
    ):
        if refused:
            with pytest.raises(RelayRejection) as raised:
                await firecrawl_accounts._require_credits("u1")
            assert raised.value.code == RelayError.COST_EXCEEDS_BALANCE
        else:
            await firecrawl_accounts._require_credits("u1")


def test_no_two_user_ids_share_an_alias():
    """An id shaped like another id's digest was passed through as it, so the
    two users got one address, and Firecrawl gives one address one account."""
    alias = firecrawl_accounts.alias_email
    uuid_id = "6f1c2a9e-0b7d-4c55-9e1a-2f3b4c5d6e7f"
    hashed = alias("User-A", "example.com")

    assert alias(uuid_id, "example.com") == f"{uuid_id}@example.com"
    assert hashed == alias("User-A", "example.com")
    assert hashed != alias("user-a", "example.com")
    assert alias(hashed.split("@")[0], "example.com") != hashed


def test_external_ids_do_not_fold_case_or_pass_through_addresses():
    external_id = firecrawl_accounts._external_user_id
    user = "User-A@example.com"
    assert external_id(user) != external_id(user.lower())
    assert "@" not in external_id(user)
    assert external_id(external_id(user)) != external_id(user)


@pytest.mark.parametrize(("status", "retryable"), [(500, True), (504, True), (502, True), (404, False)])
def test_a_partner_server_error_is_answered_as_one_to_retry(status, retryable):
    """A 500 or 504 from the partner API told the caller to stop, though it
    clears on a later attempt as a 502 does."""
    import httpx

    refused = firecrawl_accounts._unavailable(httpx.Response(status, json={}))

    assert (refused.code, refused.retryable) == ("upstream_error", retryable)


@pytest.mark.asyncio
async def test_slow_provisioning_bounds_dedicated_sessions_and_releases_on_cancel(monkeypatch):
    started = asyncio.Event()

    async def slow_post(*args):
        started.set()
        await asyncio.Event().wait()

    partner = AsyncMock(side_effect=slow_post)
    monkeypatch.setattr(firecrawl_accounts, "_PROVISION_SLOTS", asyncio.BoundedSemaphore(1))
    provision = firecrawl_accounts.provision_firecrawl_account
    with _firecrawl(partner, []), patch.object(
        firecrawl_accounts, "try_own_session_lock", side_effect=lambda key: nullcontext(True)
    ) as session:
        first = asyncio.create_task(provision("first"))
        try:
            await asyncio.wait_for(started.wait(), 2)
            with pytest.raises(AccountUnavailable) as busy:
                await provision("second")
            assert busy.value.retryable
            session.assert_called_once()
            partner.assert_awaited_once()
            firecrawl_accounts._remember_refusal.assert_not_awaited()
        finally:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
        partner.side_effect = None
        partner.return_value = {"apiKey": "retry-key"}
        await provision("second")
        assert await firecrawl_accounts.db.get_account_key("second") == "retry-key"
