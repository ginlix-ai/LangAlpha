"""What ``sanitize_error_text`` must scrub before exception text is delivered."""

from __future__ import annotations

import pytest

from src.utils.error_text import sanitize_error_text


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://svc:hunter2@db.example:5432/app",
        "redis://default:s3cret@cache.example:6379/0",
        "amqp://guest:guest@broker.example:5672/",
    ],
)
def test_a_connection_dsn_never_carries_its_password_through(dsn: str) -> None:
    """The exceptions this scrubber exists for are connection failures, and
    those quote a DSN rather than an http(s) URL."""
    scrubbed = sanitize_error_text(f"connection failed: {dsn}")

    assert "hunter2" not in scrubbed
    assert "s3cret" not in scrubbed
    assert ":guest@" not in scrubbed
    # The host survives — it is the diagnostic, and the credential is not.
    assert ".example" in scrubbed


def test_the_scheme_survives_so_the_message_still_reads() -> None:
    assert sanitize_error_text("GET https://u:p@api.example/v1 failed") == (
        "GET https://api.example/v1 failed"
    )


def test_ordinary_text_with_an_at_sign_is_left_alone() -> None:
    """Only userinfo directly after a scheme is credential-shaped; an address
    or a decorator in a traceback is not."""
    text = "raised in @retry wrapper; contact ops@example.com"

    assert sanitize_error_text(text) == text


@pytest.mark.parametrize(
    "name",
    # The names this scrubber matched before it read the logs' vocabulary.
    ["key", "apikey", "token", "secret", "password", "credential", "KEY", "Token"],
)
def test_a_credential_query_parameter_loses_its_value(name: str) -> None:
    scrubbed = sanitize_error_text(f"400 for url https://api.example/v1?{name}=s3cret&alt=json")

    assert scrubbed == f"400 for url https://api.example/v1?{name}=[REDACTED]&alt=json"


@pytest.mark.parametrize(
    "name",
    ["access_token", "client_secret", "X-Amz-Signature", "sig", "code", "state", "jwt", "grant", "api%5Fkey"],
)
def test_the_request_logs_credential_names_are_scrubbed_here_too(name: str) -> None:
    """The scrubber shares the logs' vocabulary, which reads more names than
    the six it once listed, a short value included."""
    scrubbed = sanitize_error_text(f"GET https://api.example/v1?symbol=AAPL&{name}=s3cret failed")

    assert scrubbed == f"GET https://api.example/v1?symbol=AAPL&{name}=[REDACTED] failed"


@pytest.mark.parametrize(
    ("text", "scrubbed"),
    [
        pytest.param("?password=pa#s3cret&x=1", "?password=[REDACTED]&x=1", id="raw-hash-in-value"),
        pytest.param("?next=/a?token=s3cret", "?next=/a?token=[REDACTED]", id="name-inside-another-value"),
        pytest.param("postgresql://svc:pa@s3cret@db.example/app", "postgresql://db.example/app", id="raw-at-in-password"),
        pytest.param("redis://svc:pa#s3cret@cache.example", "redis://cache.example", id="raw-hash-in-password"),
        pytest.param("https://u:p?@h.example:token=s3cret", "https://h.example:token=[REDACTED]", id="userinfo-holds-the-query-mark"),
    ],
)
def test_a_raw_character_in_a_credential_hides_none_of_it(text: str, scrubbed: str) -> None:
    assert sanitize_error_text(text) == scrubbed


# Text run through these patterns can be a request target of any length, and
# the logging filters run on the event loop: every pattern must stay linear.
_LONG = 64_000
_TIME_BOUND_S = 0.5


@pytest.mark.parametrize("tail", ["", "@", "=", "&", "/", "?", " ", "://", "x"])
@pytest.mark.parametrize(
    "unit",
    ["a", "1", "-", ".", "+", "%", "=", "&", "?", "/", ":", " ", "a://", "Bearer ", "sk-", "AIza", "api_key="],
)
def test_no_scrubbing_pattern_slows_down_on_a_long_run(unit: str, tail: str) -> None:
    import time

    from src.utils.error_text import redact_key_shapes, redact_url_credentials

    text = "/" + unit * (_LONG // len(unit)) + tail
    start = time.perf_counter()
    redact_url_credentials(text, "***")
    redact_key_shapes(text)
    assert time.perf_counter() - start < _TIME_BOUND_S


def test_a_long_run_of_letters_before_an_at_sign_is_scrubbed_in_linear_time() -> None:
    import time

    from src.utils.error_text import redact_url_credentials

    text = "x" * 200_000 + "@"
    start = time.perf_counter()
    assert redact_url_credentials(text, "***") == text
    assert time.perf_counter() - start < _TIME_BOUND_S

