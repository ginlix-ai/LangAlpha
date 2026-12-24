"""The reconciler's decision matrix, with the destructive branches pinned.

``_decide`` is the whole two-way sync contract in one function: which of
pull-up / push-down / import / arbitrate / delete a given (sandbox report, DB
row) pair earns. The operations themselves are stubbed here so each case
asserts the *decision*, not the transfer.

Two invariants get explicit coverage because a regression in either destroys
user content silently: every destructive action carries the state it was
decided against (``expectTreeHash`` / ``expectAbsent``), and content beats
deletion on both sides.
"""

import io
import zipfile
from types import SimpleNamespace

import pytest

from harness.agent.middleware.skills.lock import MANAGED_SOURCE_TYPE
from src.server.services.user_skills import reconcile


def _rep(
    *,
    present: bool = True,
    tree_hash: str | None = "tree-1",
    entry: dict | None = None,
    syncable: bool = True,
    well_formed: bool = True,
) -> dict:
    return {
        "present": present,
        "treeHash": tree_hash,
        "entry": entry,
        "syncable": syncable,
        "wellFormed": well_formed,
    }


def _entry(owner: str = "user", source_type: str = MANAGED_SOURCE_TYPE, **sync) -> dict:
    entry: dict = {"name": "demo", "owner": owner, "sourceType": source_type}
    if sync:
        entry["sync"] = dict(sync)
    return entry


def _linked_entry(skill_id: str = "sk-1", tree: str = "tree-1", db: str = "db-1") -> dict:
    return _entry(
        linkedSkillId=skill_id, syncedTreeHash=tree, syncedDbHash=db
    )


def _row(
    *,
    skill_id: str = "sk-1",
    content_hash: str = "db-1",
    enabled: bool = True,
    name: str = "demo",
) -> dict:
    return {
        "user_skill_id": skill_id,
        "name": name,
        "content_hash": content_hash,
        "enabled": enabled,
        "archive_key": "user-skills/u/abc.zip",
        "workspace_id": "ws-1",
    }


class _Calls(dict):
    """Records which stubbed operation ran, with its keyword arguments."""

    def recorder(self, key):
        async def _run(ctx, name, *args, **kwargs):
            self.setdefault(key, []).append(kwargs)

        return _run


@pytest.fixture
def ctx(monkeypatch):
    calls = _Calls()
    for op in ("_pull_up", "_push_down", "_import_new", "_absorb_user_shadow"):
        monkeypatch.setattr(reconcile, op, calls.recorder(op))
    pass_ctx = reconcile._Pass(
        sandbox=object(),
        user_id="u-1",
        workspace_id="ws-1",
        scope_id="ws-1",
        report={},
        ws_rows={},
        user_rows={},
        base="/home/workspace/acme-ab12/.agents/skills",
    )
    pass_ctx.calls = calls  # type: ignore[attr-defined]
    return pass_ctx


def _ops(ctx) -> list[str]:
    return [a["op"] for a in ctx.actions]


def _action(ctx, op: str) -> dict:
    return next(a for a in ctx.actions if a["op"] == op)


# ---------------------------------------------------------------------------
# Ownership
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_platform_entry_is_not_the_reconcilers_business(ctx):
    ctx.report["demo"] = _rep(entry=_entry(owner="platform", source_type="platform"))
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.actions == [] and ctx.calls == {}


# ---------------------------------------------------------------------------
# Disabled rows: withdraw the copy, keep the content
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_disabled_row_with_clean_tree_deletes_the_dir_under_guard(ctx):
    ctx.report["demo"] = _rep(entry=_linked_entry())
    ctx.ws_rows["demo"] = _row(enabled=False)

    await reconcile._decide(ctx, "demo")

    assert _action(ctx, "delete_dir")["expectTreeHash"] == "tree-1"
    assert ctx.stats.dir_deletes == 1


@pytest.mark.asyncio
async def test_disabled_row_with_unpulled_edits_pulls_up_before_deleting(ctx):
    ctx.report["demo"] = _rep(tree_hash="tree-2", entry=_linked_entry(tree="tree-1"))
    ctx.ws_rows["demo"] = _row(enabled=False)

    await reconcile._decide(ctx, "demo")

    assert "_pull_up" in ctx.calls
    assert "delete_dir" not in _ops(ctx)


@pytest.mark.asyncio
async def test_disabled_row_with_unsyncable_tree_touches_nothing(ctx):
    ctx.report["demo"] = _rep(entry=_linked_entry(), syncable=False)
    ctx.ws_rows["demo"] = _row(enabled=False)

    await reconcile._decide(ctx, "demo")

    assert ctx.actions == [] and ctx.calls == {}
    assert ctx.stats.skipped == 1


@pytest.mark.asyncio
async def test_a_catalog_named_folder_that_cannot_be_withdrawn_is_reported_blocking(ctx):
    ctx.withdrawn = frozenset({"demo"})
    ctx.report["demo"] = _rep(entry=_linked_entry(), syncable=False)
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.actions == [] and ctx.calls == {}
    assert ctx.stats.blocked == ["demo"]


@pytest.mark.asyncio
async def test_a_disabled_folder_left_in_place_blocks_nothing(ctx):
    ctx.report["demo"] = _rep(entry=_linked_entry(), syncable=False)
    ctx.ws_rows["demo"] = _row(enabled=False)

    await reconcile._decide(ctx, "demo")

    assert ctx.stats.blocked == []


@pytest.mark.asyncio
async def test_disabled_row_with_no_dir_drops_only_the_ledger_entry(ctx):
    ctx.report["demo"] = _rep(present=False, tree_hash=None, entry=_linked_entry())
    ctx.ws_rows["demo"] = _row(enabled=False)

    await reconcile._decide(ctx, "demo")

    assert _ops(ctx) == ["remove_entry"]


# ---------------------------------------------------------------------------
# Linked: both sides present
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_both_sides_unchanged_is_a_no_op(ctx):
    ctx.report["demo"] = _rep(entry=_linked_entry())
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.actions == [] and ctx.calls == {}


@pytest.mark.asyncio
async def test_tree_dirty_alone_pulls_up_without_conflict(ctx):
    ctx.report["demo"] = _rep(tree_hash="tree-2", entry=_linked_entry())
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.calls["_pull_up"] == [{"conflict": False}]


@pytest.mark.asyncio
async def test_row_dirty_alone_pushes_down(ctx):
    ctx.report["demo"] = _rep(entry=_linked_entry())
    ctx.ws_rows["demo"] = _row(content_hash="db-2")

    await reconcile._decide(ctx, "demo")

    assert "_push_down" in ctx.calls and ctx.stats.pushed == 1


@pytest.mark.asyncio
async def test_both_dirty_goes_through_the_arbiter(ctx):
    ctx.report["demo"] = _rep(tree_hash="tree-2", entry=_linked_entry())
    ctx.ws_rows["demo"] = _row(content_hash="db-2")

    await reconcile._decide(ctx, "demo")

    assert ctx.calls["_pull_up"] == [{"conflict": True}]


@pytest.mark.asyncio
async def test_relinked_name_arbitrates_rather_than_trusting_the_ref(ctx):
    """The name maps to a different row now — deleted and recreated over the
    API while this sandbox slept."""
    ctx.report["demo"] = _rep(entry=_linked_entry(skill_id="sk-old"))
    ctx.ws_rows["demo"] = _row(skill_id="sk-new")

    await reconcile._decide(ctx, "demo")

    assert ctx.calls["_pull_up"] == [{"conflict": True}]


# ---------------------------------------------------------------------------
# Linked: the row is gone
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_row_deleted_and_tree_clean_removes_the_dir_under_guard(ctx, monkeypatch):
    monkeypatch.setattr(
        reconcile, "get_user_skill_by_id", _async_return(None)
    )
    ctx.report["demo"] = _rep(entry=_linked_entry())

    await reconcile._decide(ctx, "demo")

    assert _action(ctx, "delete_dir")["expectTreeHash"] == "tree-1"
    assert ctx.stats.dir_deletes == 1


@pytest.mark.asyncio
async def test_row_deleted_but_tree_edited_survives_as_a_new_row(ctx, monkeypatch):
    monkeypatch.setattr(reconcile, "get_user_skill_by_id", _async_return(None))
    ctx.report["demo"] = _rep(tree_hash="tree-2", entry=_linked_entry())

    await reconcile._decide(ctx, "demo")

    assert "_import_new" in ctx.calls
    assert "delete_dir" not in _ops(ctx)


@pytest.mark.asyncio
async def test_row_deleted_and_tree_unsyncable_is_kept_as_agent_content(ctx, monkeypatch):
    monkeypatch.setattr(reconcile, "get_user_skill_by_id", _async_return(None))
    ctx.report["demo"] = _rep(entry=_linked_entry(), syncable=False)

    await reconcile._decide(ctx, "demo")

    assert _ops(ctx) == ["set_entry"]


@pytest.mark.asyncio
async def test_row_promoted_to_the_user_tier_only_drops_the_link(ctx, monkeypatch):
    promoted = _row()
    promoted["workspace_id"] = None
    monkeypatch.setattr(reconcile, "get_user_skill_by_id", _async_return(promoted))
    ctx.report["demo"] = _rep(entry=_linked_entry())

    await reconcile._decide(ctx, "demo")

    assert _action(ctx, "update_sync")["sync"] is None
    assert ctx.stats.healed == 1


# ---------------------------------------------------------------------------
# Linked: the dir is gone
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_dir_deleted_with_a_dirty_row_re_delivers_it(ctx):
    ctx.report["demo"] = _rep(present=False, tree_hash=None, entry=_linked_entry())
    ctx.ws_rows["demo"] = _row(content_hash="db-2")

    await reconcile._decide(ctx, "demo")

    assert "_push_down" in ctx.calls and ctx.stats.pushed == 1


@pytest.mark.asyncio
async def test_dir_deleted_with_a_clean_row_propagates_the_deletion(ctx, monkeypatch):
    deleted: list[tuple] = []

    async def _cas(user_id, skill_id, expect):
        deleted.append((user_id, skill_id, expect))
        return {"archive_key": "user-skills/u/abc.zip"}

    dropped: list[str] = []

    async def _drop(user_id, key):
        dropped.append(key)

    monkeypatch.setattr(reconcile, "delete_user_skill_cas", _cas)
    monkeypatch.setattr(reconcile, "drop_archive_if_unused", _drop)
    ctx.report["demo"] = _rep(present=False, tree_hash=None, entry=_linked_entry())
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert deleted == [("u-1", "sk-1", "db-1")]
    assert dropped == ["user-skills/u/abc.zip"]
    assert _ops(ctx) == ["remove_entry"]


@pytest.mark.asyncio
async def test_dir_missing_while_a_restore_is_unfinished_deletes_nothing(ctx, monkeypatch):
    """A restore that failed a skill's files leaves its ledger entry and no
    dir, which reads as a deletion until the restore completes."""

    async def _cas(user_id, skill_id, expect):
        raise AssertionError("a restore gap must not delete the row")

    monkeypatch.setattr(reconcile, "delete_user_skill_cas", _cas)
    ctx.restore_incomplete = True
    ctx.report["demo"] = _rep(present=False, tree_hash=None, entry=_linked_entry())
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert _ops(ctx) == []
    assert ctx.stats.skipped == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["_pull_up", "_import_new", "_absorb_user_shadow"])
async def test_an_unfinished_restore_sends_nothing_to_the_db(monkeypatch, op):
    """A half-restored tree reads as an agent's edit, and pulled up it would
    truncate the row the restore is about to match."""

    async def _download(ctx, name):
        raise AssertionError("an unfinished restore's tree must not be read")

    monkeypatch.setattr(reconcile, "_download_validated", _download)
    ctx = reconcile._Pass(
        sandbox=object(),
        user_id="u-1",
        workspace_id="ws-1",
        scope_id="ws-1",
        report={},
        ws_rows={},
        user_rows={},
        base="/home/workspace/acme-ab12/.agents/skills",
        restore_incomplete=True,
    )
    args = {"_pull_up": (_row(),), "_import_new": (), "_absorb_user_shadow": (_row(),)}
    kwargs = {"conflict": False} if op == "_pull_up" else {}

    await getattr(reconcile, op)(ctx, "demo", *args[op], **kwargs)

    assert ctx.actions == []
    assert ctx.stats.skipped == 1


@pytest.mark.asyncio
async def test_a_restore_waiting_on_the_pass_freezes_it(monkeypatch):
    """A restore raises the flag before it waits on this pass's lock, so the
    tree the report read is about to be replaced; the flag is read after the
    report, where that restore already shows."""
    flag = {"up": False}

    async def _report(sandbox, *, base, shared=None):
        flag["up"] = True
        return reconcile.skill_sync.TierReport(
            {"demo": _rep(tree_hash="tree-2", entry=_linked_entry(tree="tree-1"))}, 0
        )

    async def _flag(workspace_id):
        return flag["up"]

    async def _rows(user_id, *, workspace_id=None):
        return [_row()] if workspace_id else []

    async def _download(ctx, name):
        raise AssertionError("a half-restored tree must not be read")

    async def _noop(*args, **kwargs):
        return []

    monkeypatch.setattr(reconcile.skill_sync, "scan", _report)
    monkeypatch.setattr(reconcile.skill_sync, "skills_base", lambda sandbox: "/home/workspace/.agents/skills")
    monkeypatch.setattr(reconcile.skill_sync, "apply_actions", _noop)
    monkeypatch.setattr(reconcile, "files_restore_incomplete", _flag)
    monkeypatch.setattr(reconcile, "list_user_skills", _rows)
    monkeypatch.setattr(reconcile, "_download_validated", _download)
    monkeypatch.setattr(reconcile, "_link_shared", _noop)

    stats = await reconcile._run_pass(
        object(),
        "u-1",
        "ws-1",
        "test",
        SimpleNamespace(skills="/home/workspace/acme-ab12/.agents/skills"),
    )

    assert (stats.pulled, stats.skipped, stats.failures) == (0, 1, 0)


# ---------------------------------------------------------------------------
# Unlinked state
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_row_with_no_sandbox_trace_is_delivered(ctx):
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert "_push_down" in ctx.calls and ctx.stats.pushed == 1


@pytest.mark.asyncio
async def test_managed_delivery_of_a_workspace_row_is_adopted(ctx):
    ctx.report["demo"] = _rep(entry=_entry())
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert "_push_down" in ctx.calls and ctx.stats.adopted == 1


@pytest.mark.asyncio
async def test_agent_installed_dir_shadowing_a_user_skill_absorbs_it(ctx):
    ctx.report["demo"] = _rep(entry=None)
    ctx.user_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert "_absorb_user_shadow" in ctx.calls


@pytest.mark.asyncio
async def test_brand_new_agent_installed_dir_is_imported(ctx):
    ctx.report["demo"] = _rep(entry=None)

    await reconcile._decide(ctx, "demo")

    assert "_import_new" in ctx.calls


@pytest.mark.asyncio
async def test_agent_installed_entry_without_a_dir_is_forgotten(ctx):
    ctx.report["demo"] = _rep(
        present=False, tree_hash=None, entry=_entry(source_type="agent")
    )

    await reconcile._decide(ctx, "demo")

    assert _ops(ctx) == ["remove_entry"]


@pytest.mark.asyncio
async def test_managed_entry_without_a_dir_or_row_is_left_to_the_prune_path(ctx):
    """User-tier delivery and orphan cleanup both belong to the generic
    managed path; the reconciler owns workspace rows only."""
    ctx.report["demo"] = _rep(present=False, tree_hash=None, entry=_entry())

    await reconcile._decide(ctx, "demo")

    assert ctx.actions == [] and ctx.calls == {}


def _async_return(value):
    async def _run(*args, **kwargs):
        return value

    return _run


class TestFailuresThatDependOnOtherRows:
    """A failure the fingerprint cannot see the remedy for must not suppress.

    ``lastFailedSync`` keys on this skill's tree hash and this row's content
    hash. The per-user caps and the sibling-alias check read *other* rows, so
    deleting a skill to free quota or renaming the sibling moves neither half
    of the key: suppressing there wedges the skill for the life of the sandbox,
    silently, and no user action clears it.
    """

    @staticmethod
    def _pass():
        # Not the shared ``ctx`` fixture: that one stubs ``_pull_up`` itself,
        # and these two tests call the real transfer functions.
        return reconcile._Pass(
            sandbox=object(),
            user_id="u-1",
            workspace_id="ws-1",
            scope_id="ws-1",
            report={},
            ws_rows={},
            user_rows={},
            base="/home/workspace/acme-ab12/.agents/skills",
        )

    @staticmethod
    def _validated():
        from src.server.services.user_skills.validate import ValidatedSkill

        return ValidatedSkill(
            name="demo",
            description="d",
            license=None,
            frontmatter={},
            allowed_tools=[],
            skill_md="---\nname: demo\n---\n",
            canonical_zip=b"PK\x05\x06" + b"\x00" * 18,
            content_hash="db-2",
            file_count=1,
        )

    @pytest.mark.asyncio
    async def test_the_import_insert_retries(self, monkeypatch):
        monkeypatch.setattr(
            reconcile, "_store", _async_return((None, b"zip"))
        )
        monkeypatch.setattr(
            reconcile, "drop_archive_if_unused", _async_return(None)
        )

        async def _raise(*a, **k):
            raise ValueError("Maximum of 50 skills per user reached")

        monkeypatch.setattr(reconcile, "create_user_skill", _raise)

        with pytest.raises(reconcile._SyncFailure) as exc:
            await reconcile._create_linked_row(
                self._pass(), "demo", self._validated(), "tree-2"
            )
        assert exc.value.suppress is False

    @pytest.mark.asyncio
    async def test_the_pull_up_write_retries(self, monkeypatch):
        monkeypatch.setattr(
            reconcile, "_store", _async_return((None, b"zip"))
        )
        monkeypatch.setattr(
            reconcile, "drop_archive_if_unused", _async_return(None)
        )
        monkeypatch.setattr(
            reconcile,
            "_download_validated",
            _async_return((self._validated(), "tree-2")),
        )

        async def _raise(*a, **k):
            raise ValueError("Skill storage limit reached")

        monkeypatch.setattr(reconcile, "update_user_skill_content_cas", _raise)

        with pytest.raises(reconcile._SyncFailure) as exc:
            await reconcile._pull_up(
                self._pass(), "demo", _row(), conflict=False
            )
        assert exc.value.suppress is False


@pytest.mark.asyncio
async def test_a_skill_renamed_in_its_folder_is_not_pulled_up(monkeypatch):
    """The agent edits ``name:`` in a linked skill's SKILL.md. Its archive is
    rooted at the new name, so storing it under this row would leave the row
    with no files and extract over the skill that does carry that name."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("demo/SKILL.md", "---\nname: other\ndescription: d\n---\n")
    monkeypatch.setattr(
        reconcile.skill_sync,
        "download_tree",
        _async_return((buf.getvalue(), "tree-2")),
    )
    monkeypatch.setattr(reconcile, "_store", _async_return((None, b"zip")))
    monkeypatch.setattr(reconcile, "drop_archive_if_unused", _async_return(None))
    writes: list[dict] = []

    async def _write(*a, **k):
        writes.append(k)
        return {}, None

    monkeypatch.setattr(reconcile, "update_user_skill_content_cas", _write)

    with pytest.raises(reconcile._SyncFailure) as exc:
        await reconcile._pull_up(
            TestFailuresThatDependOnOtherRows._pass(), "demo", _row(), conflict=False
        )
    assert exc.value.suppress is True
    assert writes == []


# ---------------------------------------------------------------------------
# Withdrawing a legacy managed delivery: the DB wins, nothing is pulled up
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["catalog", "disabled"])
async def test_a_legacy_managed_delivery_is_withdrawn_without_being_pulled_up(ctx, why):
    """Its bytes are the server's (``_decide_managed``): stale ones must not
    land over newer row content just because the row is withdrawn."""
    if why == "catalog":
        ctx.withdrawn = frozenset({"demo"})
    ctx.report["demo"] = _rep(tree_hash="tree-stale", entry=_entry())
    ctx.ws_rows["demo"] = _row(content_hash="db-newer", enabled=why != "disabled")

    await reconcile._decide(ctx, "demo")

    assert ctx.calls == {}
    assert _action(ctx, "delete_dir")["expectTreeHash"] == "tree-stale"
    assert ctx.stats.dir_deletes == 1


@pytest.mark.asyncio
async def test_a_catalog_withdrawn_linked_copy_with_edits_is_still_pulled_up(ctx):
    ctx.withdrawn = frozenset({"demo"})
    ctx.report["demo"] = _rep(tree_hash="tree-2", entry=_linked_entry(tree="tree-1"))
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.calls["_pull_up"] == [{"conflict": False}]
    assert "delete_dir" not in _ops(ctx)


@pytest.mark.asyncio
async def test_a_catalog_withdrawn_folder_the_agent_made_is_pulled_up_as_a_conflict(ctx):
    ctx.withdrawn = frozenset({"demo"})
    ctx.report["demo"] = _rep(entry=None)
    ctx.ws_rows["demo"] = _row()

    await reconcile._decide(ctx, "demo")

    assert ctx.calls["_pull_up"] == [{"conflict": True}]


# ---------------------------------------------------------------------------
# A catalog-taken folder left in place stays out of the link step's removals
# ---------------------------------------------------------------------------


@pytest.fixture
def catalog_pass(monkeypatch):
    """One pass over a workspace whose row ``demo`` a catalog skill takes,
    with the link call captured. Set ``state["report"]`` and, to stand in for
    the apply, ``state["results"]``."""
    from unittest.mock import AsyncMock

    from src.server.services.org_catalog.delivery import CatalogDelivery

    state: dict = {"report": {}, "results": [], "links": []}

    async def _report(sandbox, *, base, shared=None):
        return reconcile.skill_sync.TierReport(state["report"], 0)

    async def _apply(sandbox, actions, *, base):
        state["actions"] = actions
        return state["results"]

    async def _rows(user_id, *, workspace_id=None):
        return [_row()] if workspace_id else []

    async def _link(sandbox, *, base, user_base, disabled=(), withheld=(), own=()):
        state["links"].append(sorted(own))
        return {"linked": [], "relinked": [], "pruned": [], "blocked": [], "unpinned": []}

    monkeypatch.setattr(reconcile.skill_sync, "scan", _report)
    monkeypatch.setattr(reconcile.skill_sync, "apply_actions", _apply)
    monkeypatch.setattr(reconcile.skill_sync, "link_shared_skills", _link)
    monkeypatch.setattr(reconcile.skill_sync, "skills_base", lambda sandbox: "/home/workspace/.agents/skills")
    monkeypatch.setattr(reconcile, "files_restore_incomplete", AsyncMock(return_value=False))
    monkeypatch.setattr(reconcile, "list_user_skills", _rows)
    monkeypatch.setattr(
        reconcile, "catalog_delivery", AsyncMock(return_value=CatalogDelivery(({"name": "demo"},)))
    )
    monkeypatch.setattr(
        reconcile, "workspace_skill_exclusions", AsyncMock(return_value=(set(), frozenset()))
    )

    async def run():
        return await reconcile._run_pass(
            object(),
            "u-1",
            "ws-1",
            "test",
            SimpleNamespace(skills="/home/workspace/acme-ab12/.agents/skills"),
        )

    state["run"] = run
    return state


@pytest.mark.asyncio
async def test_a_legacy_managed_folder_left_in_place_is_kept_from_the_link_step(catalog_pass):
    """Its entry reads as the shared tier's, so the link step would hand the
    folder ``_withdraw`` kept back to the catalog skill, deleting it."""
    catalog_pass["report"] = {"demo": _rep(entry=_entry(), syncable=False)}

    stats = await catalog_pass["run"]()

    assert stats.blocked == ["demo"]
    assert catalog_pass["links"] == [["demo"]]


@pytest.mark.asyncio
async def test_a_legacy_managed_folder_whose_delete_drifts_is_kept_from_the_link_step(
    catalog_pass,
):
    catalog_pass["report"] = {"demo": _rep(entry=_entry())}
    catalog_pass["results"] = [{"op": "delete_dir", "name": "demo", "ok": False, "drift": True}]

    stats = await catalog_pass["run"]()

    assert [a["op"] for a in catalog_pass["actions"]] == ["delete_dir"]
    assert stats.blocked == ["demo"]
    assert catalog_pass["links"] == [["demo"]]


@pytest.mark.asyncio
async def test_a_withdrawal_whose_pull_up_fails_counts_the_folder_as_blocked(
    catalog_pass, monkeypatch
):
    async def _download(ctx, name):
        raise reconcile._SyncFailure("download", "exec died", suppress=False)

    monkeypatch.setattr(reconcile, "_download_validated", _download)
    catalog_pass["report"] = {"demo": _rep(entry=None)}

    stats = await catalog_pass["run"]()

    assert (stats.failures, stats.blocked) == (1, ["demo"])
    assert catalog_pass["links"] == [["demo"]]


@pytest.mark.asyncio
async def test_a_withdrawn_folder_that_goes_is_left_to_the_link_step(catalog_pass):
    catalog_pass["report"] = {"demo": _rep(entry=_linked_entry())}
    catalog_pass["results"] = [{"op": "delete_dir", "name": "demo", "ok": True}]

    stats = await catalog_pass["run"]()

    assert stats.blocked == []
    assert catalog_pass["links"] == [[]]
