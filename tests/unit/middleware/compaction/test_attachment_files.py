"""Where compaction keeps the attachments it takes out of the summarized messages."""

import base64

import pytest
from langchain_core.messages import HumanMessage

from harness.agent.middleware.compaction import aoffload_base64_content


class _Backend:
    def __init__(self):
        self.files = {}

    async def aupload_files(self, files):
        self.files.update(files)
        return [None for _ in files]


def _image(data: bytes, id: str) -> HumanMessage:
    url = f"data:image/png;base64,{base64.b64encode(data).decode()}"
    return HumanMessage(content=[{"type": "image_url", "image_url": {"url": url}}], id=id)


@pytest.mark.asyncio
async def test_ids_that_start_alike_keep_their_own_files():
    """langchain-core names a new message ``lc_`` and a uuid, so ids no longer
    differ from their first characters on."""
    backend = _Backend()
    messages = [_image(b"one", "lc_711e652a"), _image(b"two", "lc_711e6e15")]
    await aoffload_base64_content(backend, messages, thread_id="t")
    assert sorted(backend.files.values()) == [b"one", b"two"]
