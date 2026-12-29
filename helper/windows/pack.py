"""Turn an exported container into the archive WSL imports, named by its
digest beside the release manifest, which then names it."""

import gzip
import hashlib
import json
import sys
import tarfile
from pathlib import Path

source, manifest = Path(sys.argv[1]), Path(sys.argv[2])
made = manifest.with_suffix(".wsl.new")
# Docker's own marks: with them, programs take the environment for a container.
# WSL writes resolv.conf itself, and would leave one that is there.
leave = {".dockerenv", "etc/resolv.conf", "etc/hostname", "etc/hosts"}
with (
    tarfile.open(source) as old,
    made.open("wb") as raw,
    gzip.GzipFile("", "wb", 9, raw, mtime=0) as packed,
    tarfile.open(fileobj=packed, mode="w", format=tarfile.PAX_FORMAT) as new,
):
    for member in old:
        if member.name.removeprefix("./") not in leave:
            new.addfile(member, old.extractfile(member) if member.isreg() else None)
with made.open("rb") as archive:
    digest = hashlib.file_digest(archive, "sha256").hexdigest()
made.rename(manifest.with_name(f"{digest}.wsl"))
release = json.loads(manifest.read_text()) if manifest.exists() else {}
manifest.write_text(json.dumps({**release, "windows": digest}, indent=2) + "\n")
print(digest)
