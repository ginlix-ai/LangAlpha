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


@pytest.mark.asyncio
async def test_a_pdf_that_cannot_be_saved_keeps_its_own_name():
    class _Full(_Backend):
        async def aupload_files(self, files):
            raise OSError("disk full")

    pdf = {
        "type": "file",
        "filename": "report.pdf",
        "base64": base64.b64encode(b"%PDF").decode(),
        "mime_type": "application/pdf",
    }
    message = HumanMessage(content=[pdf], id="lc_1")
    [left] = await aoffload_base64_content(_Full(), [message], thread_id="t")
    assert left.content == [{"type": "text", "text": "[PDF: report.pdf]"}]
