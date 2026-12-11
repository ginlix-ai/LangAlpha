# Live Progress

A Bash or ExecuteCode run can show the user how far along it is while it runs, on its call and, once it moves to the background, beside the message box. Use it for any run you expect to take more than about half a minute. You never see progress yourself, so print what you need to read in the output.

## From Python

In ExecuteCode or a script Bash runs:

```python
import job_progress

for symbol in job_progress.track(symbols, label="Download"):
    fetch(symbol)

for i, day in enumerate(days, 1):
    step(day)
    job_progress.update(done=i, total=len(days), label="Backtest", message=str(day))
```

- `track(iterable, label=..., total=None)` wraps a loop, takes `total` from `len()` when it can, and ends the bar as done when the loop finishes or as failed when it raises. A `break` also ends it as failed, so after a `break` that found what it wanted, end it yourself: `job_progress.update("Download", label="Download", state="done")`, the label as its id. A `track` kept in a variable stays open after a `break`: call its `close()` first, or closing it later marks the bar failed again.
- `update(id="", *, done, total, percent, label, message, state)` sets a bar. Each call replaces all of that bar's fields, so pass every field you want shown. `state="done"` or `"error"` ends the bar early.
- Calls are throttled to 4 writes a second per bar, so call on every step.

## From the shell

Append one line per update to `$LANGALPHA_PROGRESS_FILE`:

```bash
echo "3/20 fetching AAPL" >> "$LANGALPHA_PROGRESS_FILE"   # 3 of 20, then a message
echo "45% training" >> "$LANGALPHA_PROGRESS_FILE"          # a percent, then a message
echo "compiling" >> "$LANGALPHA_PROGRESS_FILE"             # a message alone
```

Shell lines are not throttled: write at most a few a second. A JSON line sets the fields by name: `{"id": "dl", "label": "Download", "done": 3, "total": 20, "message": "AAPL", "state": "running"}`.

## Several bars at once

Every update with no id sets the same bar, the run's status line, which suits steps that run one after another. Work that runs at the same time names an id per bar: `update("train", ...)`, `track(...)` (its id is its label), or a `[id] ` prefix in the shell:

```bash
( for i in $(seq 1 50); do echo "[download] $i/50 file $i" >> "$LANGALPHA_PROGRESS_FILE"; sleep 0.2; done ) &
( for e in $(seq 1 20); do echo "[train] $((e * 5))% epoch $e" >> "$LANGALPHA_PROGRESS_FILE"; sleep 0.5; done ) &
wait
```

An id is up to 64 letters, digits, `_`, `.`, `:` or `-`; `track` and `update` turn any other text into a valid id of their own, the same for the same text. A run shows at most 16 bars.

## A pack's own kind of progress

A pack can draw a bar its own way. Its line names `kind` as `<pack>.<name>`, each part a lowercase letter followed by lowercase letters, digits or `_` (`example.fetch_pages`, never `example.fetchPages`), and puts its own payload under `data`, a JSON object under 4 KB:

```python
job_progress.update("pages", kind="example.fetch_pages", done=3, total=9, data={"hosts": hosts[-5:]})
```

A line of any other kind is dropped. The generic fields still matter: where the pack does not run, the bar is drawn from them alone. `data` reaches the page at most every 5 seconds per bar, and at once on the bar's last update.

## What the user sees

- Label and message are cut to 200 characters and shown as plain text.
- A bar with no update for a minute is shown as stalled, so give a long step a new message at least that often.
- When the run ends, all its bars close.
