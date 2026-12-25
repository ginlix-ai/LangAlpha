"""The work in progress on a computer, which keeps it and the folders on it."""

from typing import Any, Dict, List

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.server.database import pool
from src.server.database.claude_code_hosted import CLI_COMPUTER
from src.server.database.home_workspace import STAND_IN_COMPUTER

_RUNS = """
    SELECT 'turn' AS kind, r.conversation_response_id AS id, NULL AS task_id,
           t.conversation_thread_id AS thread_id, t.title, r.user_id
    FROM conversation_responses r
    JOIN conversation_threads t USING (conversation_thread_id)
    JOIN workspaces w ON w.workspace_id = t.workspace_id
    WHERE r.status = 'in_progress' AND ({turn})
    UNION ALL
    SELECT 'task', r.task_run_id, r.task_id,
           t.conversation_thread_id, t.title, r.user_id
    FROM subagent_runs r
    JOIN conversation_threads t ON t.conversation_thread_id = r.thread_id
    JOIN workspaces w ON w.workspace_id = t.workspace_id
    WHERE r.status = 'in_progress' AND ({task})
"""

_HERE = "w.computer_id = %(computer)s"
_TURN_HOSTED = "r.metadata @> %(cli)s OR r.metadata @> %(stand_in)s"
_TASK_HOSTED = "r.replay_facts @> %(cli)s OR r.replay_facts @> %(stand_in)s"

#: Turns and subagent runs whose workspace is on ``%(computer)s``, which are
#: those that reach the folders there.
RUNS_ON_COMPUTER = _RUNS.format(turn=_HERE, task=_HERE)

#: Those the computer runs for a workspace on another: a Claude Code CLI, or
#: Home's stand-in. They keep it too, as ``computer_has_active_run`` and
#: ``count_open_runs_for_computer`` count them.
_RUNS_FOR_ELSEWHERE = _RUNS.format(turn=_TURN_HOSTED, task=_TASK_HOSTED)
_RUNS_KEEPING_COMPUTER = _RUNS.format(
    turn=f"{_HERE} OR {_TURN_HOSTED}", task=f"{_HERE} OR {_TASK_HOSTED}"
)

#: Handed-off commands running on ``%(computer)s``, which can outlive their turns.
COMMANDS_ON_COMPUTER = """
    SELECT 'command' AS kind, c.command_id AS id, NULL AS task_id,
           c.conversation_thread_id AS thread_id, t.title, c.user_id
    FROM command_runs c
    LEFT JOIN conversation_threads t USING (conversation_thread_id)
    WHERE c.computer_id = %(computer)s AND c.status = 'running'
"""


def _params(computer_id: str) -> Dict[str, Any]:
    return {
        "computer": computer_id,
        "cli": Jsonb({CLI_COMPUTER: computer_id}),
        "stand_in": Jsonb({STAND_IN_COMPUTER: computer_id}),
    }


async def runs_for_elsewhere(computer_id: str) -> bool:
    """Whether the computer runs a turn or subagent for a workspace on another."""
    async with pool.get_db_connection() as conn:
        cur = await conn.execute(_RUNS_FOR_ELSEWHERE + " LIMIT 1", _params(computer_id))
        return await cur.fetchone() is not None


async def work_on_computer(computer_id: str) -> List[Dict[str, Any]]:
    """Every turn, subagent run and background command that keeps the
    computer busy: its ``kind``, ``id``, ``thread_id`` with that thread's
    ``title``, the ``user_id`` it runs for, and a task's ``task_id``."""
    async with pool.get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            work: List[Dict[str, Any]] = []
            for query in (_RUNS_KEEPING_COMPUTER, COMMANDS_ON_COMPUTER):
                await cur.execute(query, _params(computer_id))
                work += await cur.fetchall()
    return [{**w, "id": str(w["id"]), "thread_id": str(w["thread_id"])} for w in work]
