# Subagents

**Subagents** (`agent/subagents/`): three of the agent's own (`research`, `general-purpose`, `report-builder`) and two the finance pack adds (`data-prep`, `equity-analyst`, `src/packs/finance/subagents.py`), all enabled by default; more user-defined ones from `agent_config.yaml`. The main agent stops a running one with `Task(action="stop")`: the user's stop (`cancel_dispatch.stop_subagent_task_for_agent`, through the ledger and the cancel nudge), stamped with `AGENT_STOP_ERROR_TYPE` as the run's failure so the agent's notices tell it from the user's. Any stopped task resumes (`Task(action="resume")`), whoever stopped it.

_Bare paths are relative to `src/harness/`; `agent_config.yaml` is at the repository root._
