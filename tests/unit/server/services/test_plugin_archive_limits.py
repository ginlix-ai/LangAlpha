"""Archive caps that must hold before the bytes they guard are spent.

Each archive here is crafted so that a cap checked only after the work is
done still refuses it, so the tests measure the work: memory a parse or an
inflation allocated, or how far a stream was inflated.
"""

import gzip
import io
import struct
import tarfile
import tracemalloc
import zipfile

import pytest

from src.server.services.plugins import archive
from src.server.services.plugins.errors import PluginFatal


def _codes(exc: pytest.ExceptionInfo[PluginFatal]) -> set[str]:
    return {d.code for d in exc.value.diagnostics}


def _directory_bomb(records: int, *, zip64: bool) -> bytes:
    """One empty stored member and ``records`` central-directory records all
    pointing at it, under end records that claim a single entry."""
    local = struct.pack(
        "<4s5H3L2H", b"PK\x03\x04", 20, 0, 0, 0, 0, 0, 0, 0, 1, 0
    ) + b"a"
    record = struct.pack(
        "<4s6H3L5H2L",
        b"PK\x01\x02", 20, 20, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0,
    ) + b"a"
    directory = record * records
    if not zip64:
        end = struct.pack(
            "<4s4H2LH", b"PK\x05\x06", 0, 0, 1, 1,
            len(directory), len(local), 0,
        )
        return local + directory + end
    end64 = struct.pack(
        "<4sQ2H2L4Q", b"PK\x06\x06", 44, 45, 45, 0, 0, 1, 1,
        len(directory), len(local),
    )
    locator = struct.pack(
        "<4sLQL", b"PK\x06\x07", 0, len(local) + len(directory), 1
    )
    # The classic record defers every field to the zip64 one.
    end = struct.pack(
        "<4s4H2LH", b"PK\x05\x06", 0, 0, 0xFFFF, 0xFFFF,
        0xFFFFFFFF, 0xFFFFFFFF, 0,
    )
    return local + directory + end64 + locator + end


class TestCentralDirectoryCount:
    @pytest.mark.parametrize("zip64", [False, True])
    def test_the_bomb_is_a_directory_zipfile_reads(self, zip64):
        """Otherwise the refusal below could come from a parse that fails."""
        raw = _directory_bomb(3, zip64=zip64)
        assert len(zipfile.ZipFile(io.BytesIO(raw)).infolist()) == 3

    @pytest.mark.parametrize("zip64", [False, True])
    def test_records_are_counted_before_zipfile_parses_them(self, zip64):
        """zipfile builds an object per record before the member cap could
        look at the list, and walks the directory by its byte size, so the
        end record's entry count (one, here) bounds nothing."""
        raw = _directory_bomb(archive.MAX_MEMBERS * 6, zip64=zip64)
        tracemalloc.start()
        try:
            with pytest.raises(PluginFatal) as exc:
                archive.extract_plugin_archive(raw)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert "too_many_members" in _codes(exc)
        assert peak < len(raw)

    @pytest.mark.parametrize("located_at", ["zip64_end", "classic_end"])
    def test_a_zip64_directory_is_counted_wherever_zipfile_locates_its_end(
        self, monkeypatch, located_at
    ):
        """Newer zipfile releases locate a zip64 archive's end at its zip64
        end record, older ones at the classic one: the count reads the same
        directory under either, whichever Python runs it."""
        raw = _directory_bomb(archive.MAX_MEMBERS + 1, zip64=True)
        classic = len(raw) - zipfile.sizeEndCentDir
        zip64_end = classic - zipfile.sizeEndCentDir64Locator - zipfile.sizeEndCentDir64
        found = zipfile._EndRecData

        def end_record(fp):
            endrec = found(fp)
            endrec[zipfile._ECD_LOCATION] = zip64_end if located_at == "zip64_end" else classic
            return endrec

        monkeypatch.setattr(zipfile, "_EndRecData", end_record)
        assert archive._zip_lists_over(raw, archive.MAX_MEMBERS)

    def test_the_count_matches_the_cap_exactly(self, monkeypatch, caplog):
        monkeypatch.setattr("src.utils.refusals._seen", {})
        monkeypatch.setattr(archive, "MAX_MEMBERS", 5)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.comment = b"a comment moves the end record"
            for i in range(5):
                zf.writestr(f"f{i}.txt", b"x")
        files, _ = archive.extract_plugin_archive(buf.getvalue())
        assert len(files) == 5

        with zipfile.ZipFile(buf, "a") as zf:
            zf.writestr("f5.txt", b"x")
        with caplog.at_level("WARNING", logger=archive.logger.name), pytest.raises(PluginFatal) as exc:
            archive.extract_plugin_archive(buf.getvalue())
        assert "too_many_members" in _codes(exc)
        assert _guard_lines(caplog, "plugins.archive_limit")


def _guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]


def _lying_member(
    compress_type: int, *, symlink: bool, payload: int
) -> bytes:
    """A member whose headers claim 20 bytes and inflate to ``payload``."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("payload.bin")
        info.compress_type = compress_type
        info.create_system = 3
        info.external_attr = (0o120777 if symlink else 0o100644) << 16
        zf.writestr(info, b"\0" * payload)
    raw = bytearray(buf.getvalue())
    for sig, size_at, name_at in ((b"PK\x03\x04", 22, 30), (b"PK\x01\x02", 24, 46)):
        idx = raw.find(sig)
        while raw[idx + name_at:idx + name_at + 11] != b"payload.bin":
            idx = raw.find(sig, idx + 4)
        raw[idx + size_at:idx + size_at + 4] = (20).to_bytes(4, "little")
    return bytes(raw)


class TestUnboundedCodecs:
    @pytest.mark.parametrize(
        ("compress_type", "symlink"),
        [
            (zipfile.ZIP_BZIP2, False),
            (zipfile.ZIP_LZMA, False),
            (zipfile.ZIP_BZIP2, True),
        ],
        ids=["bzip2-file", "lzma-file", "bzip2-link"],
    )
    def test_a_codec_zipfile_inflates_unbounded_is_refused_unread(
        self, compress_type, symlink, monkeypatch, caplog
    ):
        """zipfile gives bzip2 and LZMA no output limit, so the bounded read
        that holds a deflate member to its budget still inflated all of
        these, a file's or a link target's, before anything was refused."""
        payload = 16 * 1024 * 1024
        raw = _lying_member(compress_type, symlink=symlink, payload=payload)
        monkeypatch.setattr("src.utils.refusals._seen", {})
        tracemalloc.start()
        try:
            with caplog.at_level("WARNING", logger=archive.logger.name), pytest.raises(PluginFatal) as exc:
                archive.extract_plugin_archive(raw)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert "unsupported_compression" in _codes(exc)
        [line] = _guard_lines(caplog, "plugins.archive_limit")
        assert "payload.bin" in line
        assert peak < payload // 2


class TestTarSkippedData:
    def test_skipping_a_member_cannot_inflate_past_the_budget(
        self, monkeypatch, caplog
    ):
        """A skipped member's data is seeked over, to an offset its header
        declares, and a compressed stream inflates everything on the way."""
        limit = 1024 * 1024
        monkeypatch.setattr(archive, "MAX_UNCOMPRESSED_BYTES", limit)
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            info = tarfile.TarInfo(".DS_Store")  # litter: skipped unread
            info.size = 8 * limit
            tf.addfile(info, io.BytesIO(b"\0" * info.size))

        furthest = 0

        class Spy(gzip.GzipFile):
            def seek(self, offset, whence=0):
                nonlocal furthest
                position = super().seek(offset, whence)
                furthest = max(furthest, position)
                return position

        monkeypatch.setattr(
            archive,
            "_DECOMPRESSORS",
            ((b"\x1f\x8b", lambda f: Spy(fileobj=f)),),
        )
        monkeypatch.setattr("src.utils.refusals._seen", {})
        with caplog.at_level("WARNING", logger=archive.logger.name), pytest.raises(PluginFatal) as exc:
            archive.extract_plugin_archive(buf.getvalue())
        assert "too_large" in _codes(exc)
        assert furthest <= limit
        assert _guard_lines(caplog, "plugins.archive_limit")


def _patched_record(*, flags: int = 0, version: int = 20) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("plugin.json", b"{}")
    raw = bytearray(buf.getvalue())
    idx = raw.find(b"PK\x01\x02")
    raw[idx + 6:idx + 8] = version.to_bytes(2, "little")
    raw[idx + 8:idx + 10] = flags.to_bytes(2, "little")
    raw[idx + 46:idx + 57] = b"\xff" * 11
    return bytes(raw)


class TestUnreadableDirectory:
    @pytest.mark.parametrize(
        "raw",
        [
            pytest.param(_patched_record(flags=0x800), id="name-not-utf8"),
            pytest.param(_patched_record(version=99), id="newer-zip-version"),
        ],
    )
    def test_a_directory_zipfile_cannot_read_is_a_refusal(self, raw):
        """zipfile raises UnicodeDecodeError and NotImplementedError for
        these, which reached the router as a 409 and a 500."""
        with pytest.raises(PluginFatal) as exc:
            archive.extract_plugin_archive(raw)
        assert "unreadable" in _codes(exc)
