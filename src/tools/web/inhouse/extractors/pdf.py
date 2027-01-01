"""PDF content extractor: a download with a size guard, read by ``document_text``."""

import asyncio
import logging
import re
from urllib.parse import unquote, urlparse

from src.utils.document_text import read_document
from src.utils.guarded_fetch import (
    IDENTITY_ENCODING,
    OverCap,
    UnexpectedEncoding,
    final_response,
    read_uncompressed,
)

from ..backend import CrawlOutput
from .base import ExtractorError, ContentExtractor, _validate_url, register_extractor

logger = logging.getLogger(__name__)

_MAX_PDF_SIZE = 20 * 1024 * 1024  # 20 MB
_TEXT_CAP_BYTES = 4 * 1024 * 1024
_CUT_NOTICE = (
    "\n\n[The PDF's text goes on past this point. Only its first 4 MB is here. "
    "For the rest, download the file and read the later pages with code.]"
)
#: Under the 60 s a whole crawl is given.
_READ_DEADLINE_S = 30.0
#: PDFs read at once on this worker, each in a process of its own.
_READ_CONCURRENCY = 2
_readers: asyncio.Semaphore | None = None


def _reading() -> asyncio.Semaphore:
    # Made on first use, inside the worker's own loop.
    global _readers
    if _readers is None:
        _readers = asyncio.Semaphore(_READ_CONCURRENCY)
    return _readers


@register_extractor
class PdfExtractor(ContentExtractor):
    name = "pdf"
    url_patterns = [re.compile(r"\.pdf($|\?|#)", re.IGNORECASE)]

    async def extract(self, url: str) -> CrawlOutput | None:
        _validate_url(url)

        # Stream download with size guard
        content = await self._download(url)
        if content is None:
            return None

        # Extract text
        text = await self._extract_text(content)
        if text is None:
            return None

        title = self._title_from_url(url)
        return CrawlOutput(title=title, html="", markdown=text)

    async def _download(self, url: str) -> bytes | None:
        """Download PDF with size guard. Returns None if too large or wrong type.

        Asked uncompressed and refused compressed, and each redirect's body
        left unread: decoding a chunk is unbounded, so the size guard could
        only see a compressed body after it had already expanded.
        """
        try:
            request = self._client.build_request("GET", url, headers=IDENTITY_ENCODING)
            async with final_response(self._client, request) as resp:
                resp.raise_for_status()

                # Check Content-Type
                ct = resp.headers.get("content-type", "")
                if ct and "application/pdf" not in ct:
                    return None

                # Check Content-Length if available
                cl = resp.headers.get("content-length")
                if cl and int(cl) > _MAX_PDF_SIZE:
                    logger.warning(f"PDF too large ({cl} bytes): {url}")
                    return None

                return await read_uncompressed(resp, lambda _body: _MAX_PDF_SIZE)
        except OverCap:
            # read_uncompressed logged the refusal ([guard:fetch.over_cap]).
            logger.debug(f"PDF exceeded {_MAX_PDF_SIZE} bytes during streaming")
            return None
        except UnexpectedEncoding as e:
            raise ExtractorError(
                f"Failed to download PDF: answered compressed ({e.encoding})"
            ) from e
        except ExtractorError:
            raise
        except Exception as e:
            raise ExtractorError(f"Failed to download PDF: {e}") from e

    async def _extract_text(self, content: bytes) -> str | None:
        """Read in a child, never on a thread here: parsing a long report holds
        the interpreter every request on this worker shares."""
        async with _reading():
            status, text, truncated = await read_document(
                "pdf", content, text_cap=_TEXT_CAP_BYTES, deadline=_READ_DEADLINE_S
            )
        if not text or not text.strip():
            logger.info("PDF gave no text: %s", status)
            return None
        return text + _CUT_NOTICE if truncated else text

    @staticmethod
    def _title_from_url(url: str) -> str:
        path = urlparse(url).path
        filename = path.rsplit("/", 1)[-1] if "/" in path else path
        name = re.sub(r"\.pdf$", "", unquote(filename), flags=re.IGNORECASE)
        return name or "PDF Document"
