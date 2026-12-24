# Thread transcripts

**Thread transcripts** (`agent/transcript/`, `server/services/transcripts.py`): each thread rendered from its checkpoint into turn and subagent-run JSONL in the background at turn end, only the segments that changed, stored in `thread_transcripts` (bytes in the rows; with object storage, files over 64 KiB go to blobs). Compaction saves its agent's part live and points the summary at it. The sandbox never holds a copy; the file mount serves them read-only, with a per-computer `threads.jsonl` index generated on read.

_Paths are relative to `src/harness/` (`agent/...`) or `src/` (`server/...`)._
