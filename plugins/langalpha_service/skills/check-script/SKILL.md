---
name: check-script
description: "Writing the script a scheduled check runs: what it prints to wake you or not, remembering what it has seen, feeds that cost money. Read it before you set a check with a script."
---

# A check's script

A check runs the script at each look, with no model and no conversation. What it prints decides whether you are woken, and is what you read when you are.

## What it prints

It prints what it saw, then one line starting with:

- `WAKE:` and why, when you should wake.
- `QUIET:` and the figure that says so, when it looked and nothing calls for you.
- `FAILED:` and what was missing, when a source did not answer or a file is not there. One failure is logged; a second in a row wakes you.

A script that errors, or prints none of these, has failed too. So let an unexpected error end the script: a caught one that prints nothing reads as a failure you can't explain.

```python
# watch/release.py: wakes when pandas 4 is out.
import json
from urllib.request import urlopen

with urlopen("https://pypi.org/pypi/pandas/json", timeout=30) as page:
    version = json.load(page)["info"].get("version")
if not version:
    print("FAILED: PyPI named no newest pandas")
    raise SystemExit
print(f"newest pandas on PyPI: {version}")
print("WAKE: pandas 4 is out" if int(version.split(".")[0]) >= 4 else "QUIET: still below 4")
```

It starts in the workspace folder, as your own commands do, with the same data functions and secrets, and is stopped after 5 minutes. Compute dates from today rather than writing them in, or a later look reads an old window.

## Waking once for each thing

A condition that stays true wakes you at every look. Keep what you were told about in a file beside the script, one for each wakeup, and wake only for what is not in it. Here `posts` is what the feed returned:

```python
import json, pathlib
seen_file = pathlib.Path("watch/posts.seen.json")
seen = set(json.loads(seen_file.read_text())) if seen_file.exists() else set()
new = [p for p in posts if p["id"] not in seen]
seen_file.write_text(json.dumps(sorted(seen | {p["id"] for p in posts})))
```

You are shown the first 4,000 characters of a `WAKE:`, and the rest is recorded as seen all the same. Give each new item one short line.

## When waking takes judgement

Code can't tell whether a headline matters. Give the check an `agent` as well: the script fetches and filters, prints `QUIET:` when nothing is new, and otherwise prints the new items with none of the three lines. What it printed then goes to the checker, which decides from it and reads 8,000 characters at most. Two or three `steps` are enough for that. Read `.agents/skills/setup-checker/SKILL.md` for the brief.

## Feeds that cost money

A paid channel (`alt-data`) is charged at every look: multiply its price by the number of looks, tell the user the total, and look less often when it is more than they would expect. Ask for the newest few records rather than a full page.

## Before you set it

Run it once yourself with Bash, as `python3 <path>`, and read what it prints. Set the check only when it printed one of its lines, or with an `agent` the items to judge, for a reason you can see in the output. Leave the file where it is for as long as the check is set.
