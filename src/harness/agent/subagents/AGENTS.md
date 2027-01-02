# Subagents

**Subagents** (`agent/subagents/`): three of the agent's own (`research`, `general-purpose`, `report-builder`) and two the finance pack adds (`data-prep`, `equity-analyst`, `src/packs/finance/subagents.py`), all enabled by default; more user-defined ones from `agent_config.yaml`. The main agent stops a running one with `Task(action="stop")`: the user's stop (`cancel_dispatch.stop_subagent_task_for_agent`, through the ledger and the cancel nudge), stamped with `AGENT_STOP_ERROR_TYPE` as the run's failure so the agent's notices tell it from the user's. Any stopped task resumes (`Task(action="resume")`), whoever stopped it.

**`checker`** is built in and enabled as the others are, so the user can set its model, tools and access, but no agent hands it work (`roles` is empty): a wakeup's check runs it, with no turn around it (`checker.run_checker`, `src/server/services/checks/`). It has a set number of steps, told to it as it goes, and ends in an `Answer`. Its prompt is `prompts/templates/subagents/roles/checker.md.j2`; its tools are a subagent's own with shorter descriptions, less what saves files or sets something of the user's.

_Bare paths are relative to `src/harness/`; `agent_config.yaml` is at the repository root._
