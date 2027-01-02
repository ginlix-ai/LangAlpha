"""An example library with a public catalog and a reader's private notes."""

from urllib.parse import urlsplit

from src.server.pack_api.connectors import Curation, Group, Preset

_HOST = "library.example.test"
_LIBRARY = Preset(
    name="example_library",
    label="Example Library",
    url=f"https://{_HOST}/mcp",
    description="Search books and read your notes about them.",
)
# Each holds only reads, so a page the agent wrote may call them unattended.
_GROUPS = (
    Group("catalog", 0, reads=True),
    Group("notes", 1, requires=("catalog",), reads=True),
)
_POLICY = Curation(
    tools={"catalog": ("search_books",), "notes": ("read_notes",)},
    oauth_scopes={"catalog": ("books:read",), "notes": ("notes:read",)},
    # A new tool (for example, publishing notes) needs its own consent decision.
    allow_unclassified=False,
)


class Library:
    name = "example_libraries"
    policy_rule = ""
    approvals = None

    def member_for_url(self, url: str | None) -> str | None:
        try:
            host = urlsplit(url or "").hostname
        except ValueError:
            return None
        return _LIBRARY.name if host and host.rstrip(".") == _HOST else None

    def presets(self) -> dict[str, Preset]:
        return {_LIBRARY.name: _LIBRARY}

    def groups(self) -> tuple[Group, ...]:
        return _GROUPS

    def curation(self, member: str) -> Curation | None:
        return _POLICY if member == _LIBRARY.name else None

    async def authorize_frame(
        self, member, *, tool, arguments, user_id, headers
    ) -> None:
        # These reads require no per-call approval.
        return None
