"""Pages a job's code found for the reading list, read back to the agent.

A script on the computer that turns up pages worth keeping publishes each as
a record of the pack's own kind, ``example_page``
(``job_outbox.publish("example_page", {"url": ..., "title": ...})``). When the
job ends the base hands this pack the records of that kind alone, whatever
else the job published, and they come back as text after the call's result,
or with the command's report for a command that ran past its call. Nothing
is added to the list: the agent offers the pages and adds the ones the user
keeps with ``AddReadingItem``.
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING

from harness.agent.parts import OutboxPublished

if TYPE_CHECKING:
    from harness.core.sandbox.jobs.protocol import Outbox
    from src.server.pack_api.commands import StagedReport

#: The kind of record this pack takes from a job's outbox.
KIND = "example_page"

#: Pages one run lists; past it the rest are counted.
MAX_LISTED = 20


def read_back(outbox: Outbox) -> str:
    """The pages the records name, as the agent reads them: valid ones listed
    in the order published, the rest counted with why. Parses up to the
    outbox's read limit, so the takers run it in a thread."""
    pages: list[str] = []
    refused = 0
    for line in outbox.lines:
        page = _page(line)
        if page is None:
            refused += 1
        else:
            pages.append(page)
    out = []
    if pages:
        listed = pages[:MAX_LISTED]
        more = f"\n- … {len(pages) - MAX_LISTED} more" if len(pages) > MAX_LISTED else ""
        out.append(
            "Pages this run found for the reading list (none added yet; add the ones "
            "the user keeps with AddReadingItem):\n" + "\n".join(listed) + more
        )
    if refused:
        noun = "page" if refused == 1 else "pages"
        out.append(
            f"{refused} {noun} NOT listed: each needs a title and an http(s) url "
            "with no spaces or line breaks."
        )
    if outbox.truncated:
        out.append("Pages past the outbox's size limit were cut off and NOT listed.")
    return "\n\n".join(out)


def _page(line: str) -> str | None:
    try:
        record = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if not isinstance(record, dict):
        return None
    url, title = record.get("url"), record.get("title")
    # A url is shown as written, so one holding a line break or other control
    # character, which could pass for a line of the base's own, is refused.
    if not isinstance(url, str) or not url.startswith(("http://", "https://")):
        return None
    if len(url) > 2000 or any(c.isspace() or not c.isprintable() for c in url):
        return None
    if not isinstance(title, str) or not title.strip():
        return None
    return f"- {' '.join(title.split())[:200]} ({url})"


async def read_pages(outbox: Outbox, workspace_id: str | None) -> OutboxPublished:
    """The agent part's taker: the pages follow the call's result."""
    return OutboxPublished(text=await asyncio.to_thread(read_back, outbox))


class FoundPagesOutbox:
    """The server part's taker, for a command handed off past its call: the
    pages go in the command's report, and nothing else is stored."""

    async def stage(self, outbox: Outbox, workspace_id: str | None) -> StagedReport | None:
        # Lazy: the agent part imports this module, and no server.
        from src.server.pack_api.commands import StagedReport

        text = await asyncio.to_thread(read_back, outbox)
        return StagedReport(text, label="found pages") if text else None

