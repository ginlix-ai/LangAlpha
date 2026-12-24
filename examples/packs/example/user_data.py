"""What the sample keeps of a user, and its file in the profile folder.

``reading_list.json`` shows the agent the list; the list changes only through
``AddReadingItem`` and the app, so a write to the file is refused.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict
from types import MappingProxyType
from typing import Any

from harness.agent.parts import CallContext
from src.packs.example import reading_list
from src.server.pack_api.user_data import (
    DbJsonFile,
    Plan,
    ProfileFile,
    ReadUnavailable,
    UserDataValidationError,
    render_payload,
    stamp_version,
)

READING_LIST_FILE = "reading_list.json"

_README = """\
## reading_list.json

```json
{
  "items": [
    {"id": "…", "url": "https://example.com/post", "title": "A post", "added_at": "2026-01-01T00:00:00+00:00"}
  ]
}
```

The user's reading list, newest first. It is read-only here: add a page with
the `AddReadingItem` tool.

"""

Items = list[reading_list.ReadingItem]


class ReadingListFile(ProfileFile[Items, str, None]):
    readme = _README

    async def fetch(self, user_id: str, conn: Any = None) -> Items:
        try:
            return await reading_list.list_items(user_id)
        except (reading_list.StoreMissing, reading_list.StoreSlow) as e:
            raise ReadUnavailable(str(e)) from e

    def render(self, rows: Items) -> tuple[str, str]:
        payload = stamp_version({"items": [asdict(item) for item in rows]})
        return render_payload(payload)

    async def parse(self, user_id: str, call: CallContext, content: str, served: str | None) -> str:
        return content

    async def admit(self, user_id: str, call: CallContext, parsed: str | None) -> None:
        """Refuse every change: no writer may change the list through the file."""
        raise UserDataValidationError(
            error_type="forbidden",
            file=READING_LIST_FILE,
            field_path="",
            hint="the reading list is read-only here; add a page with AddReadingItem",
        )

    def plan(self, call: CallContext, parsed: str, rows: Items) -> Plan[None]:
        return Plan(None)

    async def commit(self, user_id: str, changes: None, conn: Any) -> None:
        return None


FILES: Mapping[str, DbJsonFile[Any, Any, Any]] = MappingProxyType(
    {READING_LIST_FILE: ReadingListFile()}
)


class ExampleUserData:
    async def holds_any(self, user_id: str) -> bool:
        try:
            return bool(await reading_list.list_items(user_id))
        except (reading_list.StoreMissing, reading_list.StoreSlow):
            return False

    async def activity(self, user_id: str) -> str:
        return ""

    def profile_files(self) -> Mapping[str, DbJsonFile[Any, Any, Any]]:
        return FILES
