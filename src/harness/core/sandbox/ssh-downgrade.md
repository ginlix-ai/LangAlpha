# Downgrade an SSH computer to a pre-batch worker

Drain writers and keep the computer out of service until verification finishes.
A delayed manifest write can hide an interrupted install from the old worker.
Its uploader also cannot replace a directory with a file during rollback.

## Export from the target release

Use a maintenance session in the exact target image with its normal packs,
dependencies, CLI build and configuration loaded. Use the same source directory
as that worker. Run this in a private temporary directory with `src_dir` set
to the absolute path of its `src/` directory. The export contains executable code.

```python
import hashlib
from pathlib import Path
from zipfile import ZipFile, ZipInfo

from harness.core.sandbox._shared import _hash_dict, _internal_package_uploads
from harness.core.sandbox.providers.ssh import SSHProvider

files = _internal_package_uploads(Path(src_dir), SSHProvider)
if not files:
    raise RuntimeError("Missing target package set")
hashes = {}
with ZipFile("target.zip", "x") as bundle:
    for source, path, mode in files:
        data = source if isinstance(source, bytes) else source.read_bytes()
        item = ZipInfo(path.as_posix())
        item.external_attr = (mode or 0o600) << 16
        bundle.writestr(item, data)
        hashes[item.filename] = hashlib.sha256(data).hexdigest()
print(_hash_dict(hashes), hashlib.sha256(Path("target.zip").read_bytes()).hexdigest())
```

## Install from a single batch-capable worker

First force a sync for each workspace on this computer with its own project and
MCP registry on the batch-capable worker. Use `sync_sandbox_assets` with
`force_refresh=True`. Do this before installing the target packages because
a sync can reinstall the running worker’s packages.

The old worker can accept a new wrapper with stale docs when discovery fails.
If the check below stops the downgrade, keep the computer drained. Restore
discovery and rebuild the affected servers, or withdraw their claims from
every affected workspace. Fix any cleanup permissions and repeat the forced
syncs until the ledger and its recovery journal are clear. Keep the journal
intact for the receiver to finish recovery.

Transfer the trusted export privately. Set `version` and `checksum` from the
target session's two outputs, in order. Use the connected SSH `sandbox` in an
async maintenance session. Keep ordinary syncs stopped.

```python
import hashlib
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

from harness.core.sandbox.asset_batch import package_receipt
from harness.core.sandbox.tool_overlay import read_union_ledger

ledger = await read_union_ledger(sandbox, sandbox.layout, strict=True)
try:
    journal = await sandbox.adownload_file_bytes(sandbox.layout.union_ledger + ".pending")
except FileNotFoundError:
    journal = None
if (journal is not None or ledger.get("pending_servers") or ledger.get("pending_files")
        or ("publication" in ledger and not ledger["publication"])):
    raise RuntimeError("Resolve interrupted tool installs before downgrading")

raw = Path("target.zip").read_bytes()
if hashlib.sha256(raw).hexdigest() != checksum:
    raise RuntimeError("Target export mismatch")
with ZipFile(BytesIO(raw)) as bundle:
    files = [(bundle.read(item), Path(item.filename), item.external_attr >> 16)
             for item in bundle.infolist()]
await sandbox.asset_installer.upload_packages(sandbox, files, {}, force=True)
installed, _, writer = (await package_receipt(sandbox)).partition(b":")
if installed != version.encode() or not writer or writer.startswith(b"~"):
    raise RuntimeError("Target package install incomplete")
```

On failure keep the computer drained. Check permissions and move any unrelated
files blocking a directory rollback to a safe location, then retry. A successful
receipt covers the verified files and modes. Restart the supervisor and run a
forced workspace sync with the target worker before reopening traffic. Remove
the temporary exports from both workers.
