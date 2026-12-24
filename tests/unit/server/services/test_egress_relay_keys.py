"""The relay secret's derived keys: one per use, never the secret itself.

The arms that matter: a secret too short to key the relay is refused at boot
and at every signing and verifying call; the two derived keys differ from each
other and from the secret; a MAC made for one use never verifies for the
other; a relay JWT is signed with the secret itself until the deployment
chooses the derived key, and verified under either; an execution token signed
with the secret itself is refused.
"""

from __future__ import annotations

import time
from unittest.mock import patch

import jwt
import pytest

from src.server.services.egress import execution_token as execution_token_module
from src.server.services.egress.execution_token import (
    ExecutionTokenError,
    mint_execution_token,
    verify_execution_token,
)
from src.server.services.egress.relay_jwt import (
    ALGORITHM,
    AUDIENCE,
    ISSUER,
    LEEWAY_SECONDS,
    RelayJwtError,
    mint_relay_jwt,
    validate_relay_jwt,
)
from src.server.services.egress.relay_keys import (
    MIN_SECRET_BYTES,
    RelaySecretError,
    check_relay_secret,
    execution_token_key,
    relay_jwt_key,
    relay_jwt_signing_key,
)

SECRET ="unit-test-relay-secret-0000000000000000000000000000"
OTHER_SECRET = "unit-test-relay-secret-1111111111111111111111111111"
SHORT_SECRET = "x" * (MIN_SECRET_BYTES - 1)

USER_ID = "u-relay-keys"
WORKSPACE_ID = "ws-relay-keys"
ATTEMPT_ID = "11111111-2222-3333-4444-555555555555"
TOOL_CALL_ID = "call_relay_keys_0001"
TOOL = "sim_trade_input_order"
ARGS_SHA = "a" * 64
NOW = 1_800_000_000


def _claims(**overrides) -> dict:
    now = int(time.time())
    payload = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": USER_ID,
        "workspace_id": WORKSPACE_ID,
        "iat": now,
        "nbf": now,
        "exp": now + 600,
        "jti": "jti-relay-keys",
    }
    payload.update(overrides)
    return payload


def _exec_kwargs() -> dict:
    return {"tool_call_id": TOOL_CALL_ID, "tool": TOOL, "args_sha256": ARGS_SHA}


def _exec_token_signed_with(key: bytes) -> str:
    expires_at = NOW + 60
    signature = execution_token_module._signature(
        key, attempt_id=ATTEMPT_ID, expires_at=expires_at, **_exec_kwargs()
    )
    return f"{ATTEMPT_ID}.{expires_at}.{signature}"


# ---------------------------------------------------------------------------
# Secret strength
# ---------------------------------------------------------------------------


class TestSecretStrength:
    def test_a_secret_one_byte_short_is_refused_and_the_minimum_passes(self):
        with pytest.raises(RelaySecretError, match="at least 32"):
            check_relay_secret(SHORT_SECRET)
        check_relay_secret("x" * MIN_SECRET_BYTES)

    def test_length_is_counted_in_bytes(self):
        # 16 two-byte characters: 16 characters, 32 bytes.
        check_relay_secret("é" * 16)
        with pytest.raises(RelaySecretError):
            check_relay_secret("é" * 15 + "x")

    def test_the_refusal_never_names_the_secret(self):
        with pytest.raises(RelaySecretError) as caught:
            check_relay_secret("hunter2-short")
        assert "hunter2" not in str(caught.value)

    @pytest.mark.parametrize("derive", [relay_jwt_key, execution_token_key])
    def test_no_key_is_derived_from_a_short_secret(self, derive):
        with pytest.raises(RelaySecretError):
            derive(SHORT_SECRET)

    def test_a_relay_jwt_is_not_minted_with_a_short_secret(self):
        with pytest.raises(RelaySecretError):
            mint_relay_jwt(SHORT_SECRET, user_id=USER_ID, workspace_id=WORKSPACE_ID)

    @pytest.mark.filterwarnings("ignore:The HMAC key is")
    def test_no_relay_jwt_validates_under_a_short_secret(self):
        """Not even one signed with that very secret, the way an unchecked
        validator would have accepted it."""
        token = jwt.encode(_claims(), SHORT_SECRET, algorithm=ALGORITHM)
        with pytest.raises(RelayJwtError):
            validate_relay_jwt(SHORT_SECRET, token)

    def test_an_execution_token_is_neither_minted_nor_verified_with_a_short_secret(self):
        with pytest.raises(ExecutionTokenError, match="too short"):
            mint_execution_token(
                SHORT_SECRET, attempt_id=ATTEMPT_ID, now=NOW, **_exec_kwargs()
            )
        token = mint_execution_token(SECRET, attempt_id=ATTEMPT_ID, now=NOW, **_exec_kwargs())
        with pytest.raises(ExecutionTokenError, match="too short"):
            verify_execution_token(SHORT_SECRET, token, now=NOW, **_exec_kwargs())

    def test_an_unset_secret_still_reads_as_the_relay_turned_off(self):
        with pytest.raises(ExecutionTokenError, match="not configured"):
            mint_execution_token("", attempt_id=ATTEMPT_ID, now=NOW, **_exec_kwargs())


# ---------------------------------------------------------------------------
# Derivation
# ---------------------------------------------------------------------------


class TestDerivedKeys:
    def test_the_two_keys_differ_from_each_other_and_from_the_secret(self):
        jwt_key = relay_jwt_key(SECRET)
        exec_key = execution_token_key(SECRET)

        assert len(jwt_key) == 32 and len(exec_key) == 32
        assert jwt_key != exec_key
        assert SECRET.encode("utf-8") not in (jwt_key, exec_key)
        assert SECRET.encode("utf-8")[:32] not in (jwt_key, exec_key)

    def test_derivation_is_deterministic_and_secret_bound(self):
        """Every worker derives the same key from the same setting, and a
        different setting gives a different key."""
        assert relay_jwt_key(SECRET) == relay_jwt_key(SECRET)
        assert execution_token_key(SECRET) == execution_token_key(SECRET)
        assert relay_jwt_key(SECRET) != relay_jwt_key(OTHER_SECRET)
        assert execution_token_key(SECRET) != execution_token_key(OTHER_SECRET)

    def test_a_relay_jwt_is_signed_with_the_secret_itself_by_default(self):
        """What a build before the derived key verifies with: a replica of one
        serves the relay beside this build in a rolling deploy, and after a
        rollback, while sandboxes still hold tokens this build signed."""
        token = mint_relay_jwt(SECRET, user_id=USER_ID, workspace_id=WORKSPACE_ID).token

        jwt.decode(token, SECRET, algorithms=[ALGORITHM], audience=AUDIENCE)
        with pytest.raises(jwt.InvalidSignatureError):
            jwt.decode(token, relay_jwt_key(SECRET), algorithms=[ALGORITHM], audience=AUDIENCE)
        assert validate_relay_jwt(SECRET, token).user_id == USER_ID

    def test_a_relay_jwt_is_signed_with_the_derived_key_once_chosen(self):
        with patch("src.config.env.EGRESS_RELAY_JWT_SIGNING", "derived"):
            token = mint_relay_jwt(SECRET, user_id=USER_ID, workspace_id=WORKSPACE_ID).token

        jwt.decode(token, relay_jwt_key(SECRET), algorithms=[ALGORITHM], audience=AUDIENCE)
        with pytest.raises(jwt.InvalidSignatureError):
            jwt.decode(token, SECRET, algorithms=[ALGORITHM], audience=AUDIENCE)
        assert validate_relay_jwt(SECRET, token).user_id == USER_ID

    def test_signing_with_the_secret_itself_still_refuses_a_short_one(self):
        with pytest.raises(RelaySecretError):
            relay_jwt_signing_key(SHORT_SECRET)


# ---------------------------------------------------------------------------
# One use cannot stand in for the other
# ---------------------------------------------------------------------------


class TestPurposeSeparation:
    def test_a_relay_jwt_signed_with_the_execution_key_is_refused(self):
        token = jwt.encode(_claims(), execution_token_key(SECRET), algorithm=ALGORITHM)
        with pytest.raises(RelayJwtError):
            validate_relay_jwt(SECRET, token)

    def test_an_execution_token_signed_with_the_relay_jwt_key_is_refused(self):
        token = _exec_token_signed_with(relay_jwt_key(SECRET))
        with pytest.raises(ExecutionTokenError, match="does not match"):
            verify_execution_token(SECRET, token, now=NOW, **_exec_kwargs())

    def test_the_execution_token_round_trips_under_its_own_key(self):
        token = _exec_token_signed_with(execution_token_key(SECRET))
        parsed = verify_execution_token(SECRET, token, now=NOW, **_exec_kwargs())
        assert parsed.attempt_id == ATTEMPT_ID


# ---------------------------------------------------------------------------
# Tokens signed with the secret itself, before the keys were derived
# ---------------------------------------------------------------------------


class TestTokensSignedWithTheSecretItself:
    def test_a_relay_jwt_signed_with_the_secret_still_validates(self):
        """A sandbox may hold one for up to its TTL, and calls with it until
        its next acquire re-mints."""
        token = jwt.encode(_claims(), SECRET, algorithm=ALGORITHM)
        assert validate_relay_jwt(SECRET, token).user_id == USER_ID

    def test_the_fallback_does_not_relax_the_claims(self):
        now = int(time.time())
        expired = jwt.encode(
            _claims(iat=now - 7200, nbf=now - 7200, exp=now - LEEWAY_SECONDS - 60),
            SECRET,
            algorithm=ALGORITHM,
        )
        wrong_audience = jwt.encode(_claims(aud="elsewhere"), SECRET, algorithm=ALGORITHM)
        for token in (expired, wrong_audience):
            with pytest.raises(RelayJwtError):
                validate_relay_jwt(SECRET, token)

    def test_the_fallback_accepts_only_this_secret(self):
        token = jwt.encode(_claims(), OTHER_SECRET, algorithm=ALGORITHM)
        with pytest.raises(RelayJwtError):
            validate_relay_jwt(SECRET, token)

    def test_an_execution_token_signed_with_the_secret_is_refused(self):
        """It lives two minutes, so there is nothing to carry over."""
        token = _exec_token_signed_with(SECRET.encode("utf-8"))
        with pytest.raises(ExecutionTokenError, match="does not match"):
            verify_execution_token(SECRET, token, now=NOW, **_exec_kwargs())


# ---------------------------------------------------------------------------
# Wired in at boot
# ---------------------------------------------------------------------------


class TestBootCheck:
    def _checks(self):
        from src.server.builtin.mcp import PACK

        return PACK.server.boot_checks

    def test_the_relay_part_registers_a_boot_check_that_refuses_a_short_secret(self):
        checks = self._checks()
        assert checks
        with patch("src.config.env.EGRESS_RELAY_SECRET", SHORT_SECRET):
            with pytest.raises(RelaySecretError):
                for check in checks:
                    check()

    @pytest.mark.parametrize("secret", ["", SECRET])
    def test_the_boot_check_passes_an_unset_or_long_enough_secret(self, secret):
        with patch("src.config.env.EGRESS_RELAY_SECRET", secret):
            for check in self._checks():
                check()

    @pytest.mark.parametrize("mode", ["secret", "derived"])
    def test_the_boot_check_passes_each_signing_mode(self, mode):
        with patch("src.config.env.EGRESS_RELAY_SECRET", SECRET), patch(
            "src.config.env.EGRESS_RELAY_JWT_SIGNING", mode
        ):
            for check in self._checks():
                check()

    def test_the_boot_check_refuses_an_unknown_signing_mode(self):
        with patch("src.config.env.EGRESS_RELAY_SECRET", SECRET), patch(
            "src.config.env.EGRESS_RELAY_JWT_SIGNING", "hkdf"
        ):
            with pytest.raises(ValueError, match="EGRESS_RELAY_JWT_SIGNING"):
                for check in self._checks():
                    check()
