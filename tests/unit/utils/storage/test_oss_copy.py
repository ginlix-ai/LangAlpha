"""Alibaba Cloud OSS copies an object inside the bucket: a Drive copy or
move to another space has the destination's owner hold the bytes that way,
so a provider that answered "cannot" would refuse every such move of a file
the store holds."""

from __future__ import annotations

import os
import subprocess
import sys

from alibabacloud_oss_v2 import serde_utils

from src.utils.storage import oss_uploader


class _Client:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.requests: list = []

    def copy_object(self, request):
        self.requests.append(request)
        if self.fail:
            raise RuntimeError("no such key")


def test_a_copy_names_both_keys_in_the_one_bucket(monkeypatch):
    client = _Client()
    monkeypatch.setattr(oss_uploader, "get_oss_client", lambda: client)
    monkeypatch.setattr(oss_uploader.OSSConfig, "BUCKET_NAME", "b")
    assert oss_uploader.copy_object("blobs/u1/aa", "blobs/u2/aa", 5) is True
    (sent,) = client.requests
    assert (sent.bucket, sent.key) == ("b", oss_uploader.full_key("blobs/u2/aa"))
    # The header the SDK sends for it: the source in full, in the same bucket.
    assert serde_utils.encode_copy_source(sent) == "/b/" + oss_uploader.full_key("blobs/u1/aa")


def test_a_copy_the_store_refuses_answers_false(monkeypatch):
    monkeypatch.setattr(oss_uploader, "get_oss_client", lambda: _Client(fail=True))
    assert oss_uploader.copy_object("a", "b", 5) is False


def test_the_facade_hands_out_the_provider_s_copy():
    """Decided at import, so read in a fresh interpreter, with an empty
    config so the env var is what answers."""
    probe = (
        "import yaml; yaml.safe_load = lambda *a, **k: {}; "
        "from src.utils import storage; print(storage.copy_object.__module__)"
    )
    env = {**os.environ, "STORAGE_PROVIDER": "oss", "OSS_BUCKET_NAME": "b"}
    out = subprocess.run(
        [sys.executable, "-c", probe], env=env, capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == "src.utils.storage.oss_uploader"
