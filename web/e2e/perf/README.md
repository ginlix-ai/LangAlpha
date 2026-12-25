# Perf benchmarks

Benchmarks that measure how a thread opens and how streaming *feels*, none of which run in the
default e2e suite: they are all gated behind `PERF=1`.

| Spec | Question it answers |
|---|---|
| `streaming-smoothness.spec.js` | Does a long reply at token cadence keep the frame rate up under CPU throttling? |
| `typewriter.spec.js` | Does the reveal read as steady typing, and does it finish with the model? |
| `thread-open.spec.js` | How long after the replay's last byte is the newest reply on screen, and how long until the older turns are above it? |
| `return-glitch.spec.js` | When presentation falls behind state and then catches up, does the transcript jump, lose text or fling the view? |

## The canonical invocations

```bash
# Smoothness, against the shipped bundle, three runs, then the comparison.
PERF=1 PERF_BUILD=1 PERF_LABEL=<label> pnpm exec playwright test e2e/perf/streaming-smoothness.spec.js --repeat-each=3
node scripts/perf-summary.mjs <baseline-label> <label>

# The catch-up repro, one scenario at a time, read from the console.
PERF=1 pnpm exec playwright test e2e/perf/return-glitch.spec.js
```

`perf-summary.mjs` reads `perf-results/`, prints the median per label side by
side, and refuses to show a delta when two labels were measured under different
flags. `--kind typewriter` summarizes the typewriter runs instead, one table per
arrival pattern.

```bash
# Opening a 20-turn thread, five runs; each prints its numbers. PERF_CPU=1 for an unthrottled CPU.
PERF=1 PERF_BUILD=1 pnpm exec playwright test e2e/perf/thread-open.spec.js --repeat-each=5
```

## Flags

| Flag | Applies to | Effect |
|---|---|---|
| `PERF=1` | all | Required. Without it every benchmark skips. |
| `PERF_BUILD=1` | web server | Serves a production build instead of the dev server, so the numbers are the shipped bundle's. Adds a few minutes for the build; ignored unless `PERF` is set. |
| `PERF_UNMINIFIED=1` | web server | With `PERF_BUILD`, builds without minifying, so `PERF_PROFILE` names functions by their source names (`ChatView`, not `nc`). For finding what to fix, not for numbers: the unminified bundle parses slower. |
| `PERF_LABEL=<name>` | smoothness, typewriter, thread-open | Column the run is filed under. Defaults to the git short sha. |
| `PERF_HEADED=1` | all | Runs on the real display. Headless rAF caps near 110 fps with no vsync, and a headless tab never goes hidden, so the hidden-tab scenario only measures a real background tab here. |
| `PERF_CPU=<n>` | smoothness, thread-open | CPU throttling rate (default 4). |
| `PERF_CHUNK_MS=<n>` / `PERF_CHUNK_CHARS=<n>` | smoothness | Token cadence: chars per SSE event and the gap between them (defaults 8 and 8). |
| `PERF_TURNS=<n>` | thread-open | Turns in the thread (default 20). |
| `PERF_SECTIONS=<n>` | smoothness, thread-open | For thread-open, sections per reply (default 3). For smoothness, length of the reply, in fixture sections of about 1.3 KB (default 6, about 8 KB). Work that walks what is already on screen grows per chunk with the reply, so a long reply (24 is about 32 KB) is where it shows. |
| `PERF_PANEL=code` / `PERF_PANEL=tool` | smoothness | Streams with the file panel open beside the chat, at 1600x900 so the tree docks: `code` on a 300-line Python file, `tool` on one of the turn's calls, whose record is replaced once the reply is done (the run fails if the tab does not show the new output). The panel's own DOM churn is counted apart from the transcript's. |
| `PERF_RENDERS=1` | smoothness | Counts component renders by name, page-wide and under the panel when `PERF_PANEL` is set. Names are source names in a dev or `PERF_UNMINIFIED` run. Walking every commit costs main-thread time, so read renders and commits from such a run, not frame timings. |
| `PERF_PROFILE=1` | smoothness | Records a V8 CPU profile and prints self time per module and per function: what to fix next. The raw profile is saved beside the run as `.cpuprofile`, for inclusive time per component or for DevTools. |
| `PERF_TRACE=1` | smoothness | Records a Chrome trace and sums renderer time per event kind (Layout, Paint, ...), which is where the profiler's `(program)` time goes. |
| `PERF_CAST=1` | return-glitch (reload) | Records compositor frames over the catch-up and counts the magenta band painted at the top of the transcript: the ground truth for whether a frame was ever shown away from the bottom. The band shifts layout and the encoder takes main-thread time, so a `PERF_CAST` run's layout and frame numbers are not comparable with a plain run's. |
| `PERF_SHOT=<path>` | return-glitch (reload) | Screenshots the reconnecting state after the reload. |
| `PERF_SCROLL_LOG=1` | return-glitch | Records every programmatic scroll with its caller, for finding which code moved the view. |
| `PERF_NO_CAUGHT_UP=1` | return-glitch | Omits the `caught_up` marker, as a server without it would: the client falls back to a timer and the typewriter's catch-up rule. |
| `PERF_BACKLOG_MS=<n>` | return-glitch | Gap between backlog events on reconnect (default 2). `0` lets Node coalesce the whole backlog into one socket read and one React render, which is a different test. |

## Layout

- `streamFixture.js` - the deterministic reply (~8 KB, longer with `PERF_SECTIONS`) and the SSE event list built from it, plus the code file the panel scenario opens.
- `metrics.js` - the smoothness probe (frame gaps, LoAF, DOM churn), plus renders per component and one region's churn when asked.
- `probe.js` - the transcript sampler (text length, scroll position, layout shifts) plus its report, shared by the typewriter and catch-up specs.
- `rafFreeze.js` - parks rAF callbacks, standing in for a hidden tab where there is no display.
- `screencast.js` - compositor-frame capture and the magenta pixel count.
- `run.js` - where a run is filed and under what label.
