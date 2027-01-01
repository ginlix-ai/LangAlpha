# The Computer

## Processes

- **ExecuteCode** starts a fresh `python3` process each call, in your workspace folder.
- To import your own modules, run the script from Bash (`python <task>/run.py`) or put its folder on `sys.path`.
- A missing package is not reliably installed for you: `pip install` it in Bash, then run again.
- **Bash** starts a fresh shell each call, in your workspace folder. `cd` and `export` do not carry over, and stderr comes back merged with stdout.
- ExecuteCode calls wait for a free CPU slot, one per CPU of the computer, shared with other threads, subagents and sibling workspaces, so parallel ExecuteCode calls queue. Bash does not. A run moved to the background gives its slot up.
- `os.cpu_count()` and `nproc` report the host machine, not your share. `OMP_NUM_THREADS` holds your CPU count; size worker pools from it.
- On the user's own Linux machine or Windows PC, the user can limit what you use. `ssh.limits` in `la computers list --json` holds `memory_gb` and `cores`, null where there is no limit. Everything you run there shares them, other threads included, while `nproc` and `free` show the whole machine, so size workers and batches from the limits. A process that goes over `memory_gb` is killed (exit code 137). Only the user can change a limit, under "What the agent can use" in the computer's System details.
- When `$SLURM_MEM_PER_NODE` is set (`16G`), it is your real memory. The total in `free`, `/proc/meminfo` and `psutil` is then only the part attached so far, which grows to the full size as your code allocates. On such a computer:
  - A program that takes its memory limit from that total at startup can fail or spill to disk far below your real memory. DuckDB and Node are set up already. Give any other a limit, about half your memory in all: `java -Xmx8g`, Dask `LocalCluster(memory_limit="2GiB")` for each worker, Ray `ray.init(object_store_memory=4 * 2**30)`. Code that only allocates (pandas, NumPy, Polars) needs none.
  - A `NODE_OPTIONS` of your own replaces the one that sets Node's limit, so put `--max-old-space-size=<MB>` in it too.
- One disk serves every workspace on the computer, and `df -h /` shows it. Part of what it shows as used may be the Drive's cache of files you read, which makes way as you write. The low-disk warning comes late, so check before writing large data.

## What survives

| Event | Kept | Lost |
|---|---|---|
| Stop, then start | the whole disk: files, installed packages, `/tmp` | running processes, background commands included |
| Archive, then restore (after about a week stopped) | the whole disk, after a wait of up to five minutes | the same as a stop |
| Size change where the app's size-change dialog says installed programs move too | the whole disk, git history and virtual environments included | running processes, `/tmp`, images and containers held by Docker on the computer |
| Rebuild (the sandbox is lost, the size changes on any other computer, or it was deleted after long dormancy) | backed-up workspace folders | installed packages, the computer root, `/tmp`, everything under `.agents/threads/` |
| Move to another computer, by the user | workspace folders, git history included | installed packages, files outside workspace folders, `/tmp`, dependency and cache folders, and any file its report named; running processes |

- Only the user can move a computer: Settings > Computers, the computer, its ⋯ menu, Move to another computer. It can go to one they have or to a new one, and it shows what stays behind before anything moves. Where the move replaced a cloud computer, the old one is kept for 7 days and the same menu offers to move back.
- A cloud computer stops on its own about 20 minutes after the user's last turn ends, or about 5 after an automation's or wakeup's, unless the user keeps it always on. The user can pick a shorter or longer profile (Saver, Ready) in Settings > Computers; you cannot change it for them. A turn, background subagent or background command still running holds it up. It starts again in seconds when it is next needed.
- Each workspace folder is backed up after every completed turn, and on a best-effort basis before a stop. Files written after a turn ends wait for the next completed turn.
- The backup skips dependency and cache folders (`.venv`, `venv`, `node_modules`, `vendor`, `.git`, `.cache`, `__pycache__` and similar), compiled files (`.pyc`, `.so`, `.dylib`, `.o`), `.agents/threads/`, `.agents/tools/`, and single files over the size limit (at least 100 MB). A cloned repository comes back without its history, and a virtual environment does not come back usable under any name, so keep a `requirements.txt` or a setup script in the workspace and reinstall when an import fails after a rebuild.
- After a rebuild your workspace folder is restored before your turn starts; saved tool results follow during the turn. A sibling workspace is restored when it is next opened, so `../<sibling>/` can be missing until then.

## Preinstalled

Python with pandas, numpy, scipy, scikit-learn, statsmodels, matplotlib, seaborn, plotly, openpyxl, python-docx, python-pptx, pypdf, pdfplumber, reportlab, beautifulsoup4, lxml, playwright and yfinance; `rg`, `jq`, `git`, `gh`, `pandoc`, poppler, `qpdf`, LibreOffice (Writer, Calc, Impress, Draw), `uv` and Node. Check before installing.

## Data-server tools from code

- Import with `from tools.<server> import <function>`, from ExecuteCode or from a script Bash runs. A character that is not valid in a Python name becomes `_`, and a parameter named like a Python keyword (including `type` and `match`) gets a trailing `_`.
- A folder or module named `tools` next to your script hides the wrappers.
- Only servers enabled for this workspace have wrappers and docs under `.agents/tools/`; importing any other raises `ModuleNotFoundError`. `../.agents/tools/docs/` covers every server any workspace on the computer enabled, so a doc there does not mean you can call it here.
- A built-in data server reports a failure as a value, `{"error": ..., "detail": ...}`, not an exception, so check for it; other servers return their own error text. A protocol or connection failure raises `RuntimeError`.
- For `price_data`, `fundamentals`, `macro` and `options`, read snake_case fields in `data`. Rates and returns are fractions (0.05 = 5%). Look up nested fields by path, e.g. `r["units"]["session.volume"]` for `r["data"][0]["session"]["volume"]`. For `per_row`, check each row. Verify `unknown` or `provider` units before calculating.
- `price_data`, `fundamentals`, `macro` and `options` answer up to eight calls at once, and remote servers take calls in parallel, so fetch many symbols with threads. Any other local (stdio) server runs one call at a time across the whole computer. A local server idle for 15 minutes restarts on its next call, which can take half a minute.
- Never edit the wrappers under `.agents/tools/`: they are regenerated, and sibling workspaces share them.

## Secrets

`vault` reads one file for the whole computer, holding every secret the user saved under Plugins, Secrets, so code sees the same secrets from any folder, `/tmp` and the computer root included. If it says the workspace still names its own vault, that clears once the workspace starts again.

- `la vault request NAME` asks the user to type a secret in the app and waits for their answer. If the name is taken, saving replaces that value, which the app tells the user.
- `la vault import FILE` saves a .env file's new variables once the user approves their names; it never replaces a saved secret. `la` reads the file, so don't open it yourself.
- `la vault list` and `la vault delete NAME` manage the rest; each command's `--help` has its options.
- A secret saved while your code runs reaches `vault.get` within seconds, though occasionally not until the next turn. If `get` still raises `KeyError` after the request succeeded, say so rather than asking again.
