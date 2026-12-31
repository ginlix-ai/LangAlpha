"""Read a selection of transcript files, including those kept in object storage."""

import asyncio
import hashlib
import random
import ssl
import threading
from collections.abc import Callable
from contextlib import suppress
from functools import lru_cache
from typing import TypeVar

import aiohttp
import boto3
from botocore.httpsession import ProxyConfiguration
from botocore.utils import get_environ_proxies
from yarl import URL

from src.server.database import thread_transcripts as stored_db
from src.server.database.session_lock import await_settled
from src.server.database.workspace_file_blobs import BlobFetchError, blob_key
from src.utils.storage import get_provider_id, get_signed_url

_BLOB_FETCHES = 8
_DOWNLOAD_SECONDS = 20


_T = TypeVar("_T")


async def run_held(work: Callable[[], _T], *, on_cancel: Callable[[], None] = lambda: None) -> _T:
    """Release queued bytes on cancellation, but let an active worker finish,
    which ``on_cancel`` may hurry."""
    lock = threading.Lock()
    pending = [work]
    del work

    def run():
        with lock:
            if not pending:
                return
            start = pending.pop()
        return start()

    task = asyncio.create_task(asyncio.to_thread(run))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with lock:
            if pending:
                # The executor can retain a cancelled queue item. Drop its
                # reference to the bytes before releasing the reservation.
                pending.clear()
                task.cancel()
                raise
        on_cancel()
        # How the work ended is no longer the answer: the cancellation is.
        with suppress(Exception):
            await await_settled(task)
        raise


@lru_cache(maxsize=1)
def _verified_context(bundle: str) -> ssl.SSLContext:
    return ssl.create_default_context(cafile=bundle)


def _signed_request(key: str) -> tuple[URL, str | None, ssl.SSLContext | bool]:
    url = get_signed_url(key, 60)
    if not url:
        raise BlobFetchError("Could not sign transcript download")
    # Match the SDK's proxy and bypass rules without enabling netrc credentials.
    proxy = ProxyConfiguration(get_environ_proxies(url)).proxy_url_for(url)
    # Signing goes through boto3.client on the default session. Resolve the
    # same environment or profile setting that botocore uses for verify.
    verify: ssl.SSLContext | bool = True
    if url.startswith("https:") and get_provider_id() not in ("oss", "none"):
        session = boto3.DEFAULT_SESSION
        bundle = session and session._session.get_config_variable("ca_bundle")
        if bundle:
            try:
                verify = _verified_context(bundle)
            except OSError as exc:
                raise BlobFetchError("Could not load storage CA bundle") from exc
    return URL(url, encoded=True), proxy, verify


async def _download(session: aiohttp.ClientSession, file: stored_db.ListedFile) -> bytes:
    # A blocking SDK read can outlive cancellation as long as a peer keeps
    # trickling bytes. Sign locally, then read on a cancellable connection.
    key = blob_key(file.user_id, file.sha256)
    url, proxy, verify = await asyncio.to_thread(_signed_request, key)
    # Match the store's three retries. The enclosing deadline covers every
    # attempt and backoff. Never retry an invalid object or signature.
    for attempt in range(4):
        async with session.get(url, proxy=proxy, ssl=verify, allow_redirects=False) as response:
            if response.status == 200:
                if response.content_length not in (None, file.byte_len):
                    raise BlobFetchError("Transcript object has the wrong size")
                data = await response.content.readexactly(file.byte_len)
                if await response.content.read(1):
                    raise BlobFetchError("Oversized transcript object")
                break
            if response.status not in (429, 500, 502, 503, 504) or attempt == 3:
                raise BlobFetchError("Transcript object unavailable")
        await asyncio.sleep(random.uniform(0, 2**attempt))
    if await run_held(lambda: hashlib.sha256(data).hexdigest()) != file.sha256:
        raise BlobFetchError("Transcript object hash mismatch")
    return data


_READ_ERRORS = (TimeoutError, asyncio.IncompleteReadError, aiohttp.ClientError, BlobFetchError)


async def read_turn_files(
    files: list[stored_db.ListedFile], *, prefix_until: float | None = None
) -> list[bytes]:
    """Drive needs every file. Numbered reads can use the contiguous prefix
    downloaded by their deadline if it already fills the response."""
    held: dict[stored_db.ListedFile, bytes] = {}
    gate = asyncio.Semaphore(_BLOB_FETCHES)

    async def load(file: stored_db.ListedFile) -> None:
        async with gate:
            try:
                # A queued Drive file gets its own allowance once admitted.
                async with asyncio.timeout(_DOWNLOAD_SECONDS):
                    held[file] = await _download(session, file)
            except _READ_ERRORS:
                if prefix_until is None:
                    raise
                # A later failure must not cancel earlier turns still in flight.

    try:
        async with asyncio.timeout_at(prefix_until):
            held = await stored_db.load_transcript_contents(files)
            missing = [f for f in files if f not in held]
            if missing:
                async with (
                    aiohttp.ClientSession(auto_decompress=False) as session,
                    asyncio.TaskGroup() as tasks,
                ):
                    pending = [(f, tasks.create_task(load(f))) for f in missing]
                    if prefix_until is not None:
                        for file, task in pending:
                            await task
                            if file not in held:
                                raise BlobFetchError("Incomplete transcript")
    except* _READ_ERRORS:
        # All readers have closed. Never expose signed URLs to the caller.
        if prefix_until is None:
            raise BlobFetchError("Transcript download failed") from None
    result = []
    for file in files:
        if file not in held:
            if prefix_until is None:
                raise BlobFetchError("Incomplete transcript")
            break
        result.append(held[file])
    return result
