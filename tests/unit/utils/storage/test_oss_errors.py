"""What the OSS provider answers when a call succeeds or the store refuses it,
through the real SDK: its exception classes and its presigner's argument types
are what a stand-in would get wrong."""

from __future__ import annotations

from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlsplit

import alibabacloud_oss_v2 as oss
import pytest
from alibabacloud_oss_v2 import exceptions

from src.utils.storage import oss_uploader


def _client_answering(status: int, code: str) -> MagicMock:
    answer = dict.fromkeys(("request_id", "message", "ec", "timestamp", "request_target"))
    refusal = exceptions.OperationError(
        name="Operation",
        error=exceptions.ServiceError(status_code=status, code=code, **answer),
    )
    client = MagicMock(spec=oss.Client)
    for call in ("put_object", "get_object", "head_object", "delete_object"):
        getattr(client, call).side_effect = refusal
    return client


# The region as its endpoint spells it, and as a signature takes it.
@pytest.mark.parametrize("region", ["oss-cn-hangzhou", "cn-hangzhou"])
def test_a_signed_url_lasts_as_long_as_asked(monkeypatch, region):
    monkeypatch.setenv("OSS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("OSS_ACCESS_KEY_SECRET", "secret")
    monkeypatch.setattr(oss_uploader.OSSConfig, "REGION", region)
    monkeypatch.setattr(oss_uploader.OSSConfig, "ENDPOINT", "oss-cn-hangzhou.aliyuncs.com")
    monkeypatch.setattr(oss_uploader.OSSConfig, "BUCKET_NAME", "bucket")

    url = oss_uploader.get_signed_url("a/report.pdf", expires_in=600)

    assert url is not None
    parts = urlsplit(url)
    query = parse_qs(parts.query)
    assert parts.path == "/" + oss_uploader.full_key("a/report.pdf")
    assert query["x-oss-credential"][0].split("/")[2] == "cn-hangzhou"
    # The SDK reads the clock again as it signs, which can round a second off.
    assert int(query["x-oss-expires"][0]) in (599, 600)
    # OSS signs for seven days at most.
    assert oss_uploader.get_signed_url("a/report.pdf", expires_in=8 * 86400) is None


@pytest.mark.parametrize(
    ("status", "code", "fault"),
    [
        (404, "NoSuchKey", False),
        (404, "NoSuchBucket", True),
        # What the SDK makes of a page that is not OSS's own.
        (404, "BadErrorResponse", True),
        (403, "AccessDenied", True),
    ],
)
def test_a_refused_call_answers_rather_than_raises(monkeypatch, caplog, status, code, fault):
    client = _client_answering(status, code)
    monkeypatch.setattr(oss_uploader, "get_oss_client", lambda: client)
    monkeypatch.setattr(oss_uploader.OSSConfig, "BUCKET_NAME", "bucket")

    # A missing object is an answer; any other refusal is a fault to log.
    for read, answer in (
        (lambda: oss_uploader.get_bytes("k"), None),
        (lambda: oss_uploader.get_bytes_range("k", 0, 4), None),
        (lambda: oss_uploader.does_object_exist("k"), False),
    ):
        caplog.clear()
        assert read() is answer
        assert bool(caplog.records) is fault

    assert oss_uploader.upload_bytes("k", b"x") is False
    assert oss_uploader.delete_object("k") is False
