"""The web server's logs hide no fewer query credentials than the backend's.

Caddy's log filter redacts query parameters with one pattern, while the
backend's records read a name through ``is_credential_param``. The pattern is
run here on names the backend hides and names it keeps, in the cases a client
sends them, so the two cannot drift apart.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from src.utils.error_text import is_credential_param

CADDYFILE = Path(__file__).resolve().parents[3] / "deploy" / "web" / "Caddyfile"

_SNIPPET = re.compile(
    r"\(query_credentials\)\s*\{\s*\{args\[0\]\}\s+regexp\s+"
    r'"(?P<pattern>[^"]+)"\s+"(?P<value>[^"]+)"\s*\}'
)


def _active(text: str) -> str:
    """``text`` without its comment lines, so a directive commented out does
    not count as one in force. A ``#`` later in a line is left: the pattern
    holds one."""
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


def test_a_commented_out_directive_is_not_read_as_one():
    text = "(log_credentials) {\n\t# import query_credentials resp_headers>Location\n\t# request>headers>X-Api-Key delete\n}"
    assert "query_credentials" not in _active(text) and "delete" not in _active(text)


def _redact(uri: str) -> str:
    """``uri`` as the log filter writes it: Go's ``${1}`` read as Python's."""
    snippet = _SNIPPET.search(_active(CADDYFILE.read_text()))
    assert snippet, f"no query_credentials regexp snippet in {CADDYFILE}"
    value = re.sub(r"\$\{(\d+)\}", r"\\g<\1>", snippet.group("value"))
    return re.sub(snippet.group("pattern"), value, uri)


@pytest.mark.parametrize("field", ["request>uri", "resp_headers>Location"])
def test_the_log_filter_redacts_the_query_of(field):
    imports = re.findall(r"import\s+query_credentials\s+(\S+)", _active(CADDYFILE.read_text()))
    assert field in imports, f"{CADDYFILE} logs the query in {field} unredacted"


@pytest.mark.parametrize(
    "name",
    [
        # What the backend hides, in the cases clients send it.
        "token",
        "Token",
        "TOKEN",
        "access_token",
        "Access_Token",
        "refresh_token",
        "id_token",
        "token_hash",
        "authToken",
        "sessionToken",
        "code",
        "Code",
        "state",
        "State",
        "key",
        "KEY",
        "api_key",
        "Api-Key",
        "apikey",
        "apiKey",
        "grant",
        "ticket",
        "Ticket",
        "password",
        "Password",
        "secret",
        "client_secret",
        "sig",
        "Sig",
        "signature",
        "Signature",
        "X-Amz-Signature",
        "x-amz-signature",
        "X-Amz-Credential",
        "X-Amz-Security-Token",
        "X-Goog-Signature",
        "X-Goog-Credential",
        "auth",
        "jwt",
        "JWT",
        # What it keeps.
        "limit",
        "symbol",
        "interval",
        "path",
        "type",
        "codes",
        "keyword",
        "monkey",
        "author",
        "statement",
        "cursor",
    ],
)
def test_caddy_and_the_backend_agree_on(name):
    logged = _redact(f"/api/v1/x?limit=5&{name}=SECRETVALUE&page=2")
    assert ("SECRETVALUE" not in logged) is is_credential_param(name), logged
    assert logged.startswith("/api/v1/x?limit=5&") and logged.endswith("&page=2"), (
        logged
    )


def test_a_redirect_s_fragment_credentials_are_redacted():
    logged = _redact("https://app.example/cb#access_token=t1&refresh_token=t2&type=x")
    assert (
        logged
        == "https://app.example/cb#access_token=REDACTED&refresh_token=REDACTED&type=x"
    )


def test_every_credential_in_one_query_is_redacted():
    logged = _redact("/ws/x?token=t1&code=c1&State=s1&next=/a?Token=t2")
    assert not re.search(r"t1|c1|s1|t2", logged), logged


_DELETED_HEADER = re.compile(r"request>headers>(?P<name>\S+)\s+delete")


@pytest.mark.parametrize(
    "header",
    [
        # Sent by sandboxes and the backend to the data routes on the public URL.
        "X-Service-Token",
        "X-Api-Key",
        "Api-Key",
        # GoTrue's key header; the service-role key travels in it too.
        "Apikey",
        "X-Goog-Api-Key",
        "X-Connector-Credential-Token",
        # The platform's operator calls.
        "X-Billing-Admin-Token",
        "X-Daytona-Preview-Token",
        # Webhooks: a shared secret, and signatures a replay inside their
        # window would reuse.
        "X-Telegram-Bot-Api-Secret-Token",
        "X-Webhook-Signature",
        "X-Webhook-Signature-V2",
        "X-Slack-Signature",
        "X-Lark-Signature",
        "X-Spectrum-Signature",
        "Stripe-Signature",
        # Where a browser's websocket carries a token.
        "Sec-Websocket-Protocol",
    ],
)
def test_credential_headers_are_left_out_of_the_access_log(header):
    # Caddy's log hides only Authorization, Proxy-Authorization, Cookie and
    # Set-Cookie on its own, and names a header in its canonical form.
    deleted = {m.group("name") for m in _DELETED_HEADER.finditer(_active(CADDYFILE.read_text()))}
    assert header in deleted, f"{CADDYFILE} logs the {header} header's value"


# A `log` block with one level of nested blocks (its `format filter { ... }`).
_LOG_BLOCK = re.compile(
    r"\blog(?:\s+(?P<name>[A-Za-z_][\w-]*))?\s*\{(?P<body>(?:[^{}]|\{[^{}]*\})*)\}"
)
_FILTERED = re.compile(r"format\s+filter\s*\{\s*import\s+log_credentials\s*\}")


def test_the_error_log_hides_what_the_access_log_hides():
    # Caddy's error log records a request it failed to serve (the backend
    # down, a timeout) with its query string and headers, and the access log's
    # filter does not reach it: it needs the same filter.
    logs = [
        (m.group("name"), m.group("body"))
        for m in _LOG_BLOCK.finditer(_active(CADDYFILE.read_text()))
    ]
    access = [body for name, body in logs if name is None]
    errors = [
        body for _, body in logs if re.search(r"\binclude\s+http\.log\.error\b", body)
    ]
    default = [body for name, body in logs if name == "default"]
    assert errors, (
        f"no log in {CADDYFILE} takes http.log.error, so Caddy's default one prints it unfiltered"
    )
    assert all(_FILTERED.search(body) for body in errors + access), (
        "the access and error logs do not both take the log_credentials filter"
    )
    assert access, f"no access log in {CADDYFILE}"
    assert default and re.search(r"\bexclude\s+http\.log\.error\b", default[0]), (
        "the default log still prints http.log.error, unfiltered"
    )


@pytest.mark.parametrize(
    "uri",
    [
        "/api/v1/wsfiles/g/GRANT.s3cret/notes/a.md",
        "/api/v1/wsfiles/g/GRANT.s3cret/a.md?download=1&limit=5",
        "/api/v1/artifacts/g/GRANT.s3cret/v/3/index.html",
        "/api/v1/artifacts/g/GRANT.s3cret/v/3/a.js?token=T0KEN",
        "https://app.example/api/v1/wsfiles/g/GRANT.s3cret/a.md",
        "/api/v1/public/shared/GRANT.s3cret/files/serve/a",
        "/api/v1/share-links/GRANT.s3cret",
        "/api/v1/shared-with-me/GRANT.s3cret",
        "/api/v1/drive-pages/GRANT.s3cret/Q3/data.csv",
    ],
)
def test_a_grant_in_the_path_is_redacted(uri):
    logged = _redact(uri)
    assert not re.search(r"GRANT|T0KEN", logged), logged
    # Only the segment goes; the rest of the path still says which route it was.
    assert logged.count("/") == uri.count("/")
    assert "REDACTED" in logged


def test_a_path_without_a_grant_is_logged_as_it_was():
    for uri in ("/api/v1/wsfiles/list?path=a.md", "/api/v1/artifacts/abc/versions", "/assets/index-1.js"):
        assert _redact(uri) == uri


def test_the_path_rule_names_the_paths_the_backend_masks():
    from src.utils.error_text import CAPABILITY_PATH_RE

    snippet = _SNIPPET.search(_active(CADDYFILE.read_text()))
    assert snippet
    prefixes = re.search(r"\(\?:([^)]*)\)/\)", CAPABILITY_PATH_RE.pattern).group(1).split("|")
    # Each segment as the rule spells it: a / there may also be sent as %2F.
    assert all(
        prefix.replace("/", "(?:/|%2f)") in snippet.group("pattern") for prefix in prefixes
    )


@pytest.mark.parametrize(
    "uri",
    [
        # The router matches and the backend routes the decoded path, while
        # the log keeps the spelling that was sent.
        "/api/v1/%77sfiles/g/GRANT.s3cret/a.md",
        "/api/v1/wsfiles/%67/GRANT.s3cret/a.md",
        "/%61pi/v1/wsfiles/g/GRANT.s3cret/a.md",
        "/api/v1/wsfiles/g/%47RANT.s3cret/a.md",
        "/api/v1/WSFILES/g/GRANT.s3cret/a.md",
        "/api/v1/wsfiles%2Fg%2FGRANT.s3cret%2Fa.md",
        "/api/v1/wsfiles%2fg/GRANT.s3cret/a.md",
        "/api%2Fv1%2Fartifacts%2Fg%2FGRANT.s3cret/v/3/index.html",
        "/api/v1/public%2Fshared/GRANT.s3cret/files/serve/a",
        "/api/v1/share-links%2FGRANT.s3cret",
        "/api/v1/%70airings/GRANT.s3cret",
        "/api/v1/sh%61re-links/GRANT.s3cret?limit=5&token=T0KEN",
        "https://app.example/api/v1/%77sfiles/g/GRANT.s3cret/a.md",
    ],
)
def test_a_grant_in_a_path_spelled_with_escapes_is_redacted(uri):
    logged = _redact(uri)
    assert not re.search(r"GRANT|T0KEN", logged), logged
    assert "REDACTED" in logged


def test_an_escaped_slash_or_space_elsewhere_in_a_path_is_logged_as_it_was():
    for uri in ("/api/v1/subagents/team%2Fwriter", "/api/v1/wsfiles/list/a%20b%2Fc.md?limit=5"):
        assert _redact(uri) == uri


@pytest.mark.parametrize("name", ["%74oken", "to%6Ben", "%41pi_key", "a%5B0%5D", "x%20y"])
def test_a_name_holding_a_percent_escape_has_its_value_redacted(name):
    # Such a name cannot be classified without decoding it (the backend does:
    # %74oken is token), so its value goes whatever the name stands for.
    logged = _redact(f"/ws/x?limit=5&{name}=SECRETVALUE&page=2")
    assert logged == f"/ws/x?limit=5&{name}=REDACTED&page=2"


def test_a_percent_escape_in_a_value_or_the_path_redacts_nothing_else():
    uri = "/a%20b/c?q=a%20b&limit=5#frag%20ment"
    assert _redact(uri) == uri


@pytest.mark.parametrize(
    "uri",
    [
        # The app's share pages, opened before any API request names the code.
        "/s/GRANT.s3cret",
        "/a/GRANT.s3cret",
        "/s/GRANT.s3cret?utm_source=x&token=T0KEN",
        "/S/GRANT.s3cret",
        "/s%2FGRANT.s3cret",
        "/%73/GRANT.s3cret",
        "https://app.example/s/GRANT.s3cret",
        "https://app.example/a/GRANT.s3cret#top",
        # A link opened in the app: on its own page, in the Drive, beside a chat.
        "/shared/GRANT.s3cret?path=/x#top",
        "/drive?shared=1&link=GRANT.s3cret&pane=1",
        "/chat/t/T1?turn=4&drive=shared%3D1%26link%3DGRANT.s3cret",
        # The app reads the two in any order, and any spelling a query may have.
        "/drive?link=GRANT.s3cret&shared=1",
        "/chat/t/T1?drive=link%3DGRANT.s3cret%26shared%3D1",
        "/chat/t/T1?drive=shared%3D1%26pane%3D1%26link%3DGRANT.s3cret",
        "/chat/t/T1?drive=shared%3D1%26link%3DGRANT.s3cret%26link%3Dx",
        "/chat/t/T1?drive=shared%3D1%26l%2569nk%3DGRANT.s3cret",
        "https://app.example/shared/GRANT.s3cret",
    ],
)
def test_a_share_page_code_is_redacted(uri):
    logged = _redact(uri)
    assert not re.search(r"GRANT|T0KEN", logged), logged
    assert "REDACTED" in logged


def test_a_segment_named_as_a_share_page_further_in_is_logged_as_it_was():
    for uri in (
        "/api/v1/wsfiles/list/a/b.md", "/assets/s/x.js", "/api/v1/workspaces/w/s/x", "/assets/shared/x.js",
        "/drive?shared=1", "/drive?file=a.md",
    ):
        assert _redact(uri) == uri
