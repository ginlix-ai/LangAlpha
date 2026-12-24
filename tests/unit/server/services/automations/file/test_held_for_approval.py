"""A save the ``la`` CLI would hold for the user's OK is refused through the
files, by the mount and the file tools alike: a delete, and a create, edit or
resume whose runs would go to another computer than the writer's
(``held.automation_held``). What ``la`` lets through unasked saves."""

from __future__ import annotations

import json
from dataclasses import replace
from uuid import UUID

import httpx
import pytest

from harness.core.sandbox.livefs_mount import CallContext
from src.server.agent_files.db_json_route import UserDataValidationError
from src.server.services.automations import file, held, lifecycle
from src.server.services.livefs.routes import LivefsError, adapt
from harness.core.sandbox.livefs_runtime.protocol import Refusal
from tests.unit.server.services.automations._check_target import CHAT_SPELLED
from tests.unit.server.services.automations.file._support import (
    BRIEF,
    CALL,
    COMPUTER,
    CREATED,
    ELSEWHERE,
    HOME,
    NEW,
    NEW_PATH,
    OTHER_COMPUTER,
    PATH,
    _backend,
    _row,
    _shown,
)


@pytest.fixture(autouse=True)
def _fresh_refusal_log(monkeypatch):
    # Refusal lines are written once a minute per key; every test starts clean.
    monkeypatch.setattr("src.utils.refusals._seen", {})


def _held_lines(caplog) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith("[guard:automations.held]")
    ]


async def _refused(save) -> UserDataValidationError:
    with pytest.raises(UserDataValidationError) as exc:
        await save
    assert exc.value.error_type == "forbidden"
    return exc.value


class TestTheMount:
    @pytest.mark.asyncio
    async def test_removing_an_automations_file_is_refused(self, db, mount, caplog):
        db.add(_row())

        with caplog.at_level("WARNING", logger=file.logger.name):
            refusal = await _refused(mount.adelete_versioned(PATH))

        assert f"`la automations delete {BRIEF}`" in refusal.hint
        assert BRIEF in db.rows
        [line] = _held_lines(caplog)
        assert "delete" in line and BRIEF in line

    @pytest.mark.asyncio
    async def test_the_daemon_answers_it_as_a_permission_error(self, db, mount):
        db.add(_row())

        with pytest.raises(LivefsError) as exc:
            await adapt(mount).delete(PATH)

        assert exc.value.code == Refusal.READ_ONLY
        assert "la automations delete" in exc.value.message
        assert BRIEF in db.rows

    @pytest.mark.asyncio
    async def test_a_create_whose_runs_go_to_another_computer_is_refused(self, db, mount, caplog):
        with caplog.at_level("WARNING", logger=file.logger.name):
            refusal = await _refused(
                mount.awrite_versioned(NEW_PATH, json.dumps({**NEW, "workspace_id": ELSEWHERE}), None)
            )
        [line] = _held_lines(caplog)
        assert "create" in line
        # Names the file and the change, never the automation's instruction.
        assert NEW["instruction"] not in line

        assert "`la automations create`" in refusal.hint
        assert db.rows == {}
        lifecycle.create_automation.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_create_elsewhere_is_refused_when_its_chat_is_not_checked_again(
        self, db, mount, check_target
    ):
        """The save checked its chat before it asked whether the change is
        held, and commits without checking it again, so a gateway down by
        then does not let it through."""

        def fail_after_the_first() -> None:
            if len(check_target.asked) > 1:
                check_target.error = httpx.ConnectError("gateway down")

        check_target.at = fail_after_the_first

        refusal = await _refused(
            mount.awrite_versioned(
                NEW_PATH,
                json.dumps({**NEW, "workspace_id": ELSEWHERE, "delivery": [CHAT_SPELLED]}),
                None,
            )
        )

        assert "`la automations create`" in refusal.hint
        assert db.rows == {}
        lifecycle.create_automation.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_create_elsewhere_is_refused_when_its_model_is_refused_as_it_is_asked(
        self, db, mount, monkeypatch
    ):
        """The save judges its model on what it read as it parsed, so a model
        refused on what is read now does not let it through unasked."""

        async def refused_now(user_id, name, workspace_id, conn=None, pref=None):
            raise lifecycle.AutomationRefusal("not hosted there", field="llm_model")

        monkeypatch.setattr(held, "check_claude_code_hosted", refused_now)

        refusal = await _refused(
            mount.awrite_versioned(NEW_PATH, json.dumps({**NEW, "workspace_id": ELSEWHERE}), None)
        )

        assert "`la automations create`" in refusal.hint
        assert db.rows == {}
        lifecycle.create_automation.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_create_on_its_own_computer_saves(self, db, mount):
        stored = await mount.awrite_versioned(NEW_PATH, json.dumps(NEW), None)

        assert stored.report.startswith('Saved new.json: created "A"')
        assert str(db.rows[CREATED]["workspace_id"]) == CALL.workspace_id

    @pytest.mark.asyncio
    async def test_its_computer_is_the_tokens_not_the_one_a_command_filed(self, db):
        """A command files the workspace it runs in, which any process on the
        computer can name; the token says which computer the save is from."""
        filed = CallContext(workspace_id=ELSEWHERE, computer_id=COMPUTER)

        await _refused(
            _backend(filed).awrite_versioned(NEW_PATH, json.dumps({**NEW, "workspace_id": ELSEWHERE}), None)
        )

    @pytest.mark.asyncio
    async def test_resuming_one_that_runs_on_another_computer_is_refused(self, db, mount):
        paused = _row(status="paused", workspace_id=UUID(ELSEWHERE))
        db.add(paused)
        _, version = await mount.aread_versioned(PATH)

        refusal = await _refused(
            mount.awrite_versioned(PATH, json.dumps({**_shown(paused), "status": "active"}), version)
        )

        assert f"`la automations resume {BRIEF}`" in refusal.hint
        assert db.rows[BRIEF]["status"] == "paused"

    @pytest.mark.asyncio
    async def test_moving_one_to_another_computer_is_refused(self, db, mount):
        db.add(_row())
        _, version = await mount.aread_versioned(PATH)

        refusal = await _refused(
            mount.awrite_versioned(PATH, json.dumps({**_shown(_row()), "workspace_id": ELSEWHERE}), version)
        )

        assert f"`la automations edit {BRIEF}`" in refusal.hint
        assert str(db.rows[BRIEF]["workspace_id"]) == HOME

    @pytest.mark.asyncio
    async def test_pausing_one_that_runs_on_another_computer_saves(self, db, mount):
        """``la`` pauses unasked: it only stops runs."""
        active = _row(workspace_id=UUID(ELSEWHERE))
        db.add(active)
        _, version = await mount.aread_versioned(PATH)

        await mount.awrite_versioned(PATH, json.dumps({**_shown(active), "status": "paused"}), version)

        assert db.rows[BRIEF]["status"] == "paused"


    @pytest.mark.asyncio
    async def test_a_file_that_appears_after_the_check_is_still_refused(self, db, mount, monkeypatch):
        """The delete's first check read no file; the row the lock then reads is judged again."""
        db.add(_row())
        read = db.get_automation_file

        async def unseen_by_the_first_check(user_id, file_name, *, conn=None, lock=False):
            return None if conn is None else await read(user_id, file_name, conn=conn, lock=lock)

        monkeypatch.setattr(db, "get_automation_file", unseen_by_the_first_check)

        refusal = await _refused(mount.adelete_versioned(PATH))

        assert f"`la automations delete {BRIEF}`" in refusal.hint
        assert BRIEF in db.rows

    @pytest.mark.parametrize(
        ("body", "command"),
        [
            ({"status": "deleted"}, f"`la automations delete {BRIEF}`"),
            ({"workspace_id": ELSEWHERE}, f"`la automations edit {BRIEF}`"),
        ],
        ids=["delete", "move-elsewhere"],
    )
    @pytest.mark.asyncio
    async def test_a_save_over_a_file_the_first_check_missed_is_judged_under_the_lock(
        self, db, mount, monkeypatch, body, command
    ):
        """The first check read no file, as while it was moved away and back,
        and the body plans as no create; the save is judged again on the row
        its lock reads, at the version the writer holds."""
        db.add(_row())
        _, version = await mount.aread_versioned(PATH)
        read = db.get_automation_file

        async def unseen_by_the_first_check(user_id, file_name, *, conn=None, lock=False):
            return None if conn is None else await read(user_id, file_name, conn=conn, lock=lock)

        monkeypatch.setattr(db, "get_automation_file", unseen_by_the_first_check)

        refusal = await _refused(mount.awrite_versioned(PATH, json.dumps(body), version))

        assert command in refusal.hint
        assert str(db.rows[BRIEF]["workspace_id"]) == HOME
        lifecycle.update_automation.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_change_the_first_check_allowed_is_not_asked_about_again(self, db, mount, monkeypatch):
        db.add(_row())
        _, version = await mount.aread_versioned(PATH)
        asked = []
        real = file.automation_held

        async def spy(*args, **kwargs):
            asked.append(args[1])
            return await real(*args, **kwargs)

        monkeypatch.setattr(file, "automation_held", spy)

        await mount.awrite_versioned(PATH, json.dumps({**_shown(_row()), "instruction": "Go."}), version)

        assert db.rows[BRIEF]["instruction"] == "Go."
        assert asked == ["edit"]

    @pytest.mark.asyncio
    async def test_clearing_the_model_while_moving_is_judged_as_it_commits(self, db, mount, monkeypatch):
        """A save writes a null the REST route drops, so the place is judged without the old model."""
        stored = _row(llm_model="claude-code-sonnet")
        db.add(stored)

        async def hosted(user_id, name, workspace_id, conn=None, pref=None):
            if name is not None and workspace_id == ELSEWHERE:
                raise lifecycle.AutomationRefusal("not hosted there", field="llm_model")

        monkeypatch.setattr(held, "check_claude_code_hosted", hosted)
        _, version = await mount.aread_versioned(PATH)

        refusal = await _refused(
            mount.awrite_versioned(
                PATH, json.dumps({**_shown(stored), "workspace_id": ELSEWHERE, "llm_model": None}), version
            )
        )

        assert f"`la automations edit {BRIEF}`" in refusal.hint
        assert str(db.rows[BRIEF]["workspace_id"]) == HOME


class TestTheFileTools:
    """In process, the writer's computer is the one its turn's workspace runs on."""

    @pytest.mark.asyncio
    async def test_status_deleted_is_refused(self, db, backend):
        db.add(_row())
        await backend.aread_range(PATH)

        refusal = await _refused(backend.awrite_text(PATH, json.dumps({"status": "deleted"})))

        assert f"`la automations delete {BRIEF}`" in refusal.hint
        assert BRIEF in db.rows

    @pytest.mark.asyncio
    async def test_a_create_in_home_on_another_computer_is_refused(self, db, backend):
        db.computers[HOME] = OTHER_COMPUTER

        await _refused(backend.awrite_text(NEW_PATH, json.dumps({**NEW, "workspace_id": "home"})))

        assert db.rows == {}

    @pytest.mark.asyncio
    async def test_a_create_in_home_on_the_same_computer_saves(self, db, backend):
        result = await backend.awrite_text(NEW_PATH, json.dumps({**NEW, "workspace_id": "home"}))

        assert result["message"].startswith('Saved new.json: created "A"')

    @pytest.mark.asyncio
    async def test_an_edit_refused_by_edit_tool_says_why(self, db, backend):
        db.add(_row(workspace_id=UUID(ELSEWHERE)))

        result = await backend.aedit_text(PATH, "Summarize the watchlist.", "Summarize the news.")

        assert result["success"] is False
        assert f"la automations edit {BRIEF}" in result["error"]
        assert db.rows[BRIEF]["instruction"] == "Summarize the watchlist."

    @pytest.mark.asyncio
    async def test_a_writer_on_no_computer_has_every_computer_as_another(self, db):
        await _refused(
            _backend(replace(CALL, workspace_id=None)).awrite_text(NEW_PATH, json.dumps({**NEW, "workspace_id": "home"}))
        )
