# Prompt templates

Jinja2 sources for the main agent's and subagents' system prompts. Rendered by
`PromptLoader` (`../loader.py`); defaults live in `../config/prompts.yaml`.
The main agent's prompt renders per role: the analyst's is the base prompt, and the
Chief of Staff's adds `components/chief_of_staff.md.j2` as a `<role>` section,
so a change there never touches a workspace's prompt or its cached prefix.
`workspace_context`, `workspace_paths`, `task_workflow` and `memory` also read
`role`: Home's `agent.md` holds what the user is
focused on and where that work lives, laid out in `<role>`, not a workspace's
index of its own work, and Home's workspace memory is how the user wants it to
work. A bot in its own conversation passes `bot_memory`, which adds its own
memory tier and `components/open_work.md.j2`, its open work, and one that works
everywhere `bot_in_home`, which takes out Home's `agent.md` and memory. Neither
prompt names the bot's folder: the `<memory>` and `<open_work>` blocks do, so
bots share a prefix. A shared section that describes the analyst's
`agent.md` argues with `<role>`, and the model then keeps both layouts. Subagents
render these sections without `role`, so they read the analyst's wording.
A turn that saves nothing (`ToolCeiling.saves_nothing`) passes `reads_only`:
`components/reads_only.md.j2` stands in for the sections on doing, delegating
and keeping work, and the sections it keeps drop their lines on writing. A line
you add on saving, running or delegating belongs behind the same gate.

Preview any surface as it renders at runtime:

```bash
uv run python scripts/utils/render_prompt.py --crawl --count-tokens
uv run python scripts/utils/render_prompt.py --subagent equity-analyst
uv run python scripts/utils/render_prompt.py --role chief_of_staff
```

## What an installed part adds

A product area installed as an agent part (`../../parts.py`) adds to these
templates without editing them. The parts' environment is built where the
process installs them, so a fault below stops it there:

- **Templates.** `AgentPart.prompt_templates` is a folder laid out like this
  one. A name is looked up here first and then in each part's folder in part
  order, so a part adds templates and replaces none. A name two folders share
  is refused when the parts' environment is built. Finance's subagent role
  templates and its trading rule live in `src/packs/finance/prompts/`.
- **Slots.** A place in a template here that a part fills is a loop over
  `slots('<slot>')`, which lists, in part order, the parts' files at
  `slots/<slot>/<part name>.md.j2`. The slot names are read off the templates
  here, so a part's file for a name none of them uses is refused rather than
  rendered nowhere. Write it with block tags only, each on its
  own line, so `trim_blocks` and `lstrip_blocks` leave the bytes around it as
  they were:

  ```jinja
  {% for t in slots('tool_guide.tiers') %}
  {% include t %}
  {% endfor %}
  ```

  The part's file carries its own gate and its blank lines. A loop may end in
  an `{% else %}` holding the text a deployment reads when no part fills the
  slot. The slots:

  | Slot | Where |
  |---|---|
  | `tool_guide.tiers` | A row of the tier table, between Core and MCP |
  | `tool_guide.routing` | A routing line, before the MCP line |
  | `tool_guide.direct_tools` | A section on the part's direct tools, after the routing lines and before `## MCP Tools` |
  | `visualizations.surfaces` | A paragraph closing the visualizations section, after the choice of surface |
  | `baseline_identity.fields` | A line of the identity list in `envelope/baseline_identity.md.j2`, after the person's own lines and before `</user_identity>`, in shared workspaces too |
  | `user_profile.sections` | Sections of the profile block in `components/user_profile.md.j2`, after the agent preferences and before the main agent's automations; the part's `ProfilePart.template_vars` are its variables |
  | `memory.user_examples` | An example file name under `.agents/user/memory/` in the memory section's layout, after the index |
  | `memory.workspace_examples` | An example file name under `.agents/memory/` in the analyst's layout, after the index |
  | `memory.user_mandate` | A section on a `user` memory, after the memory types and the dates line, outside a shared workspace |
  | `memory.not_saved_first` | A bullet of what not to save in memory, before the news bullet |
  | `memory.not_saved_last` | A bullet of what not to save in memory, after the news bullet |
  | `agent_md.examples` | The example entries of a workspace's `agent.md`; with no part filling it, the template's own four |
  | `chief_of_staff.examples` | The rows of the Chief of Staff's examples table; with no part filling it, the template's own two rows |

- **Variables.** `AgentPart.prompt_defaults` adds defaults beside
  `../config/prompts.yaml`'s, read by every render, and `prompt_vars` the
  values of one build, which the agent and the subagent compiler pass beside
  their own. A name either one already sets is refused. Finance's
  `finance_enabled`, `market_watch_enabled`, `chart_annotation_enabled` and
  `order_skill` are its own (`src/packs/finance/agent.py`), and so are
  `memory_terms`, `preference_terms` and `chief_of_staff_terms`, the words
  the sentences of `components/memory.md.j2`, `agent_preferences.md.j2` and
  `chief_of_staff.md.j2` read in place of their plain defaults, and
  `agent_focus`, what the agent does, which follows the product's identity
  on the prompt's first line. Several parts may give `agent_focus`, and the
  first in part order is the one rendered, so a pack listed after another
  adds its tools and slots without changing that line. The identity,
  `product_identity`, is the loader's own, read from the product
  (`src/config/product.py`), so no part sets it and an agent with no part
  installed still opens with it.
- **Release digest.** A file a part's prompt is made from goes in its
  `prompt_sources`, or a deploy that changes only that file does not read as
  one to a pinned thread (`../release.py`).

With no part installed every slot renders nothing but its `{% else %}`, and
the rest of each template is unchanged.

## Two guidance levels: lean and detailed

The service is model-agnostic — the same prompt has to serve frontier models
and small self-hosted ones. Frontier models regress when given procedural
scaffolding they already fold in; a 20b model falls apart without it. So the
system prompts render at one of two levels, resolved per request (see
`../guidance.py`):

```
user model_preference.prompt_guidance → config.yaml prompt.guidance → models.json prompt_guidance → detailed
```

`detailed` is the fail-safe default: an unannotated or unknown model gets more
scaffolding, never less.

### Which text has levels

Only text inside a guidance fence differs by level: the main agent's and subagents' system
prompts (`system.md.j2`, `subagent_base.md.j2` and the files they include) and
the market-watch block's `envelope/updates.md.j2`. Everything else has one
version for every model: the other `envelope/` fragments (see below), tool
names, docstrings and argument descriptions on both surfaces, tool results and
errors, skills, AGENTS.md files, and the `prompt` the agent writes in a `Task`
call. Review that text for sentences its readers do not need; it has no
lean copy to diff.

### You never write the lean version

There is one template body. **Lean is what remains when the coaching is
stripped** — it is not a second text to keep in sync. The split is:

| | Goes where | Examples |
|---|---|---|
| **Facts** the model cannot infer | Unconditional | Workspace paths, the `([domain](url))` citation format, that MCP tools exist only as Python imports from `tools.<server_name>`, memory tiers and the 200-line truncation |
| **Coaching** the model may already know | Inside a guidance fence | Worked examples, numbered procedures, rules of thumb, anti-patterns that only restate the rule above them |

A frontier model needs the facts exactly as much as a small one does. Only the
coaching varies. Anti-patterns split on the same test: the path rule in
`workspace_paths.md.j2` says which paths are relative and why a rename breaks an
absolute one in kept code, so it stays unconditional; a "don't do X" that only inverts the rule above it
is coaching. A rule the model must not break still names the target first and
gives its reason in a clause; capitals and `NEVER` are kept for the few hard
rules, since text that shouts everywhere ranks nothing.

There is a prior question, though: **a fact about one tool belongs in that
tool's own description, not here.** The model reads both, and the tool
description travels with the tool — a subagent that never binds the tool never
pays for it. A parameter table, an argument's format, a per-tool constraint:
all of that is the docstring's job. What stays in a template is what no single
tool can know, which is how tools compose: sequencing, routing between them,
what to do with a result once you have it.

### The fence rule

**A fence wraps whole blocks — a `##` section, a worked example, a bullet
list. It never splits a sentence or a line.**

```jinja
# Data Processing

Each ExecuteCode call starts a fresh Python process. Files persist, variables do not.
{% if guidance | default("detailed") == "detailed" %}

## Reusing a saved result

```python
import json
from pathlib import Path

rows = json.loads(Path("analysis/data/rows.json").read_text())
print(len(rows))
```
{% endif %}
```

**Write the fence exactly that way.** Two details carry weight:

*Compare the level by name, don't branch on a boolean.* `formatter.py` in this
same package calls its MCP tool-exposure mode `"detailed"` too, and a bare
`{% if detailed %}` does not say which of the two axes it gates. Naming the
variable at the fence does.

*Keep the `| default("detailed")`.* House style here is an explicit default at
every use site so a missing context key cannot silently decide. The other flags
default *false* because absent means feature-off; guidance defaults **detailed**
for the same reason that is the fail-safe level — a render path that forgot to
inject the key must get more scaffolding, never less. Without the filter, a
missing key resolves the comparison to false and silently goes lean.

The cost of comparing by name is that a typo in the *value* is a no-op: the
block vanishes from both tiers, and the subset invariant still passes because
lean adds nothing. `TestFenceExpressions` in `test_prompt_guidance.py` scans
every `.j2` for these two properties precisely because nothing else catches it.

Multiple fences per file are fine when the coaching genuinely belongs inline —
an example should stay next to the rule it illustrates, because the detailed
prompt is the product for the models that depend on it. What is not fine is
sentence-level gating: it makes the file unreadable and the rendered output
unpredictable.

When a component is coaching end to end, gate it at the include site in
`system.md.j2` instead of fencing its whole body.

### When the steering inverts

Rarely, a tier needs the opposite instruction rather than less of the same —
frontier models need delegation *damped* where small models need it
encouraged. That is the only case for `{% else %}`. It breaks the subset
guarantee for that block, so it also requires registering the lean-only text
in `EITHER_OR_ALLOWLIST` in
`tests/unit/harness/agent/prompts/test_lean_subset_invariant.py`, with a note
on why it inverts. The speed bump is deliberate.

### Checking your work

```bash
# What does lean drop?
uv run python scripts/utils/render_prompt.py --diff

# Resolve the level from a real model, as runtime would
uv run python scripts/utils/render_prompt.py --model claude-opus-5-6
```

`test_lean_subset_invariant.py` enforces the subset property across the main agent and
the five built-in subagents, finance's two (`data-prep`, `equity-analyst`) only in
a session that runs the finance pack; subagents a deployment defines are not covered. If it fails, lean is rendering text detailed never
sees — move it outside the fence, or register it as an either/or.
`--diff` renders only the system prompts; `test_runtime_context_templates.py`
holds each `envelope/` fragment to the same subset rule and pins the ones that
must render the same at both levels.

## Other conventions

- **`agent_preference` is echoed to the model verbatim, except for its
  structured keys.** `components/user_profile.md.j2` prints its keys as user
  instructions, so a renderer-consumed knob must not be stored there — it
  would become prompt text about itself. The keys of `AGENT_PREFERENCE`
  (`middleware/runtime_context/agent_preferences.py`) are the knobs that may:
  `answer_preferences` (`middleware/runtime_context/profile.py`) hands the
  template each one whose value is in its vocabulary as `preferences.steering`,
  which selects the main agent's paragraphs
  (the `output_format` ranking one ordered list of formats),
  and prints the rest. A subagent gets none of the paragraphs, and
  `research_depth` is worded for the role, because the Chief of Staff's
  research is often a hand-off, so `render_user_profile` takes the `role`. A
  value added to one of those vocabularies needs its paragraph in the template
  too, or `tests/unit/prompts/test_agent_preference_rendering.py` fails.
  Model-scoped settings (the guidance level among them) live in the sibling
  `model_preference` bucket, which the template never iterates.
- **`trading_permission` is not a preference.** The agent can write
  `agent_preference` (its profile files, its preference tool), so a level that
  lets orders skip approval cannot live there. It has its own table and
  endpoint, and the finance pack adds it to the turn's profile (its
  `turn_profile`, `src/packs/finance/pack.py`) when a server the workspace is
  configured with can place a live order or stage an instruction as a direct
  tool (`src/server/services/trading_rule.py`). The rule follows
  the user's settings, not this turn's binding: a lapsed grant, a connection
  waiting on re-auth or order tools the turn budget dropped leave it as it
  was, since a profile that moved with them would reach the model as a
  `profile_changed` row saying its rule changed when the user changed nothing.
  It is read off the same binding plans that stamp each order tool's
  approval, never a second read, so it cannot promise an approval step the
  turn did not wire.
  Subagents are bound no order tools, so their copy of the profile drops it.
  Beside it, `trading_asks_on` names the brokerages (by server) whose switch
  still asks at a level that skips approval, so the rule does not tell the
  model those orders go straight out, and `trading_order_skill` (set in
  `agent.py` from the user's skill switch, not from this turn's bound tools)
  adds the one pointer to the order-execution skill. It rides this block
  rather than the static prompt so a thread pinned before the user connected
  a brokerage still gets it, as a row.
- **The static prompt excludes every per-request value.** The clock, the user's
  identity, the surface this turn is running on, and anything that changes
  between turns are rendered from `templates/envelope/` and appended after the
  cache breakpoint. Putting one of them in a system template silently breaks
  prompt caching. What stays static is only the rules that hold on every turn:
  `components/time_rules.md.j2` frames what runtime context is, who it is from
  and how to resolve a time frame against the stamp. The rules that depend on
  the turn ride with it: `envelope/surface_rules.md.j2` states what the surface
  in hand accepts, inside the turn row, and only when those rules are not the
  last ones the model can still see. It holds a line only for the surfaces
  langalpha renders itself (`web`, `market_view`); any other surface sends its
  own text on the request (`ChatRequest.surface_rules`) and the template renders
  that verbatim in place of a built-in line.

- **A static prompt change reaches a running thread at its next rebuild, not
  at the deploy.** A Claude thread keeps sending the static prompt its thinking
  was produced under until a summary that keeps no turns lets it take the
  current one (`runtime_context/frozen_prompt.py`), so most edits reach it at
  its next compaction. When the old text is unsafe or contradicts the deployed
  code (a safety or trading rule, a tool or path that no longer exists), raise
  `prompt_version` in `../config/prompts.yaml` by one and set
  `rebuild_before` to the new value: every thread pinned below it rebuilds at
  its next turn start, whatever its size, at one summary each. Leave both
  alone for any other change. A build whose `prompt_version` is below a
  thread's pin, a rollback, never forces that rebuild. A change of the turn's
  configuration (a bot's profile or tool switches, `release.configuration`)
  forces it once at the next turn start; the deploy digest (`source_digest`)
  covers every installed part, whatever a turn's scope.

## `templates/envelope/`

Fragments of the runtime context, rendered by `middleware/runtime_context/`
rather than included from a system template. Three lifetimes share the
directory:

- **The market-watch block** (`header`, `updates`) is rendered once, at the
  turn's guidance level, when `src/packs/finance/market_watch.py` writes it into
  history as a `market_watch` row, and the model reads a stamp only until the
  next user message or tool result (`runtime_context/carrier.py`). Both
  fragments emit bare markdown lines, because the carrier picks the wrapper
  per call (a `<system-reminder>` block or an operator-role message), and a
  fragment that adds one nests it.
- **Baseline fragments** (`baseline_files`, `baseline_agentmd`,
  `baseline_memory`, `baseline_identity`, and the harness blocks
  `baseline_model`, `baseline_mcp_servers`, `baseline_skills`,
  `baseline_subagents` and the Chief of Staff's `baseline_activity`) land
  *inside* the cached per-thread prefix, so they must be byte-identical for
  equal inputs: no timestamps, no dict iteration, and no guidance fence. A
  guidance flip must not move them, because the model can change mid-thread.
- **Row fragments** (`turn`, `surface_rules`, `update_row`) are rendered once,
  at the turn boundary, and persisted as messages in history. `turn` is the
  stamp the turn opened with, `surface_rules` is the paragraph it carries about
  what this turn's reply has to be shaped like (langalpha's own line for `web`
  and `market_view`, otherwise the client's `surface_rules` text rendered as
  sent), and `update_row` is one thing that moved underneath the baseline.
  They are read for the rest of the thread and cannot be re-rendered, so
  nothing in them may be relative to now and none of them takes a guidance
  fence: the model that reads one back may not be the one it was written for.
  `turn` states an absolute stamp rather than an age or a countdown;
  `update_row` states none at all and leans on where it sits, directly after
  the anchor that already gives the turn its time. A change row also carries
  the paragraph explaining what a change row is, because nothing in the system
  prefix does.
  Like a tail fragment they emit bare markdown, because which wrapper they get
  (a `<system-reminder>` block or an operator-role message) is decided per call
  by `runtime_context/carrier.py`.

Guidance splits here the same way it does in a component, with one extra rule:
**lean carries state, detailed carries state plus steering.** A lean fragment is
facts and values only, on the assumption a frontier model knows what to do with
a clock. Provenance and trust labels are not steering and render at both levels.

Every line is guarded on its own value. Jinja resolves an unknown name to the
empty string, so an unwired kwarg would otherwise render a headed blank
(`**Now:** `) that reads as authoritative and says nothing; an empty section is
caught by eye on the first render, a blank stamp is not caught at all. The kwarg
each fragment expects is recorded under `envelope:` in `../config/prompts.yaml`
and pinned by `tests/unit/harness/agent/prompts/test_runtime_context_templates.py`.
