"""Codex request and response metadata shared with the SSH runner."""

CODEX_PROVIDER = "codex-oauth"
CODEX_API = "https://chatgpt.com/backend-api/codex"
CODEX_USAGE_URL = "https://chatgpt.com/backend-api/wham/usage"

# Never forward arbitrary SDK or custom model headers over the relay.
REQUEST_HEADERS = (
    "content-encoding",
    "session-id",
    "thread-id",
    "session_id",
    "x-codex-exclude",
    "x-codex-exclude-stream-fields",
)
LIMIT_HEADERS = (
    "retry-after",
    "x-codex-plan-type",
    "x-codex-rate-limit-reached-type",
    *(
        f"x-codex-{slot}-{field}"
        for slot in ("primary", "secondary")
        for field in ("used-percent", "window-minutes", "reset-at")
    ),
)
