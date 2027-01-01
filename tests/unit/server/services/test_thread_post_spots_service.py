"""Files the server puts on a group chat's posts and comments on a place in
one: the read rules a workspace's copy and a bot's files take
(``thread_posts.stored_files``), a post's stored files deleted when it is
refused (``thread_posts.service``), a page and a save (``thread_posts.files``),
and what a bot reads of a call that carries files or comes from a spot
(``report_back.mention``, ``thread_posts.history``). The SQL is proven
against Postgres in ``tests/integration/test_group_chat_files_db.py``."""

from __future__ import annotations

import subprocess
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import thread_posts as posts_db
from src.server.models.chat import MentionReport
from src.server.models.thread_post import ThreadPostIn
from src.server.services.report_back import mention
from src.server.contracts.group_chat import GroupBot
from src.server.database.shared_workspaces import SharedRow
from src.server.services.shared_workspaces.access import Access, Seat, SharedAccess
from src.server.services.thread_posts import files as post_files
from src.server.services.thread_posts import placing
from src.server.services import file_copies
from src.server.services.thread_posts import bot_copies, history, service, stored_files

from tests.unit.server.thread_rows import thread_row

THREAD = "11111111-1111-4111-8111-111111111111"
WS = "22222222-2222-4222-8222-222222222222"
BOT = "33333333-3333-4333-8333-333333333333"
POST = "44444444-4444-4444-8444-444444444444"
FILE = "66666666-6666-4666-8666-666666666666"
ME = "u-me"
WORKSPACE = {"workspace_id": WS, "user_id": "u-holder", "status": "running"}


# -- reading a workspace's files -------------------------------------------------


class _Files:
    """A reader's files: ``{relative path: bytes}``, with symlinks."""

    def __init__(self, files: dict[str, bytes], links: dict[str, str] | None = None) -> None:
        self.files, self.links = files, links or {}
        self.read_paths: list[str] = []

    async def stat(self, paths):
        out = {}
        for p in paths:
            landed = self.links.get(p, p)
            if landed in self.files:
                out[p] = (landed, len(self.files[landed]))
        return out

    async def read(self, path):
        self.read_paths.append(path)
        return self.files.get(self.links.get(path, path))


@pytest.fixture
def workspace_files():
    files = _Files({
        "deck.pdf": b"%PDF-1.7 deck",
        "notes.md": b"key sk-live-SECRET1234567890 here",
        "big.bin": b"x" * 64,
        ".git/config": b"[core]",
        ".agents/user/profile/user.json": b"{}",
        "private/t-1/a.md": b"theirs",
    })

    @asynccontextmanager
    async def reader(workspace, caller, mode):
        reader.mode = mode
        yield SimpleNamespace(files=files, work_dir="/home/workspace", previous_dirs=())

    gate = MagicMock()
    gate.hidden = AsyncMock(
        side_effect=lambda paths: {p for p in paths if p.startswith("private/")}
    )
    redactor = MagicMock()
    redactor.redact_bytes.side_effect = lambda b, vault_secrets: b.replace(
        b"sk-live-SECRET1234567890", b"[REDACTED]"
    )
    with (
        patch.object(file_copies, "snapshot_reader", reader),
        patch.object(file_copies.ThreadFolderGate, "of", MagicMock(return_value=gate)),
        patch.object(stored_files, "reached_workspace_on_computer",
                     AsyncMock(return_value=(WORKSPACE, Access("shared-x")))),
        patch.object(file_copies, "get_redactor", MagicMock(return_value=redactor)),
        patch.object(file_copies, "get_vault_secrets_for_redaction", AsyncMock(return_value={})),
    ):
        yield SimpleNamespace(files=files, reader=reader)


@pytest.mark.asyncio
async def test_a_workspace_copy_is_read_as_a_download_gives_it(workspace_files):
    found = await stored_files.workspace_copy(ME, WS, "/notes.md")
    assert (found.path, found.name, found.mime_type) == ("notes.md", "notes.md", "text/markdown")
    # Saved secrets come out of text, as from a download: the team opens it.
    assert found.content == b"key [REDACTED] here"
    # Read where the computer is warm, else from the stored copy: never started.
    assert workspace_files.reader.mode is stored_files.ReadMode.WARM_OR_STORED


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path", ["../other/deck.pdf", "nope.pdf", ".git/config", "private/t-1/a.md", "link.pdf",
             ".agents/user/profile/user.json"],
)
async def test_a_path_no_file_route_serves_is_no_file_to_copy(workspace_files, path):
    """Out of the folder, missing, always hidden, a private thread's folder,
    a link into one, or a virtual file: each answers as a missing file."""
    workspace_files.files.links["link.pdf"] = "private/t-1/a.md"
    with pytest.raises(HTTPException) as e:
        await stored_files.workspace_copy(ME, WS, path)
    assert (e.value.status_code, e.value.detail["type"]) == (404, "workspace_file_not_found")
    assert workspace_files.files.read_paths == []


@pytest.mark.asyncio
async def test_a_copy_past_its_cap_is_refused_before_it_is_read(workspace_files, monkeypatch):
    monkeypatch.setattr(stored_files, "COPY_MAX_BYTES", 10)
    with pytest.raises(HTTPException) as e:
        await stored_files.workspace_copy(ME, WS, "big.bin")
    assert (e.value.status_code, e.value.detail["type"]) == (413, "file_too_large")
    assert workspace_files.files.read_paths == []


@pytest.mark.asyncio
async def test_a_bots_files_go_all_or_none(workspace_files, monkeypatch):
    got = await stored_files.bot_files(ME, WS, ["deck.pdf", "notes.md"])
    assert [f.path for f in got] == ["deck.pdf", "notes.md"]
    assert workspace_files.reader.mode is stored_files.ReadMode.OWNER
    with pytest.raises(stored_files.NotRead) as e:
        await stored_files.bot_files(ME, WS, ["deck.pdf", "gone.csv"])
    assert (e.value.path, e.value.why) == ("gone.csv", "missing")
    monkeypatch.setattr(stored_files, "BOT_FILES_MAX_BYTES", 70)
    with pytest.raises(stored_files.NotRead) as e:
        await stored_files.bot_files(ME, WS, ["deck.pdf", "big.bin"])
    assert (e.value.path, e.value.why) == ("big.bin", "too_large")


@pytest.mark.asyncio
async def test_a_bot_whose_computer_cannot_be_read_sends_nothing(workspace_files):
    with patch.object(stored_files, "reached_workspace_on_computer",
                      AsyncMock(side_effect=HTTPException(status_code=503))):
        with pytest.raises(stored_files.NotRead) as e:
            await stored_files.bot_files(ME, WS, ["deck.pdf"])
    assert e.value.why == "unavailable"


# -- storing them ----------------------------------------------------------------


READ = [stored_files.ReadFile("out/a.csv", "a.csv", "text/csv", b"1,2")]


@pytest.mark.asyncio
async def test_with_no_object_store_postgres_takes_the_bytes():
    with patch.object(stored_files, "is_storage_enabled", lambda: False):
        (new,) = await stored_files.store(READ, bots=True)
    assert (new.content, new.object_key, new.source_path, new.size) == (b"1,2", None, "out/a.csv", 3)


@pytest.mark.asyncio
async def test_a_store_that_fails_part_way_deletes_what_it_stored():
    two = READ * 2
    with (
        patch.object(stored_files, "is_storage_enabled", lambda: True),
        patch.object(stored_files, "upload_bytes", MagicMock(side_effect=[True, False])),
        patch.object(stored_files, "delete_object", MagicMock()) as delete,
    ):
        with pytest.raises(stored_files.StoreUnreachable):
            await stored_files.store(two)
    (key,), _ = delete.call_args
    assert key.startswith("attachments/") and key.endswith("/a.csv")


# -- a post that carries them ------------------------------------------------------


@pytest.fixture
def chat():
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(
            return_value=thread_row(workspace_id=WS, group_chat=True, user_id="shared-x"))),
        patch.object(service.access, "shared_access", AsyncMock(return_value=Access(
            "shared-x", SharedAccess(SharedRow(WS, "shared-x", "org", False, ME, "members"),
                                     ME, "member")))),
        patch.object(service, "_publish", AsyncMock()),
        patch.object(stored_files, "discard", AsyncMock()) as discard,
        patch.object(stored_files, "workspace_copy",
                     AsyncMock(return_value=READ[0])) as copy,
        patch.object(stored_files, "store", AsyncMock(
            return_value=[posts_db.NewFile(FILE, "a.csv", "text/csv", 3, object_key="k")]
        )),
    ):
        yield SimpleNamespace(discard=discard, copy=copy)


def _written(**overrides) -> posts_db.Written:
    row = {
        "post_id": POST, "post_seq": 7, "number": 7, "thread_id": THREAD, "parent_id": None,
        "author_kind": "member", "user_id": ME, "user_name": "Me", "text": "",
        "created_at": datetime.now(timezone.utc), **overrides,
    }
    return posts_db.Written(row, created=True)


@pytest.mark.asyncio
async def test_a_workspace_file_is_stored_then_opens_a_spot_on_its_copy(chat):
    body = ThreadPostIn.model_validate(
        {"workspace_file": {"path": "a.csv", "anchor": {"kind": "cells",
         "ranges": [{"range": "A1:B1"}]}}}
    )
    with patch.object(posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, body)
    post = write.await_args.args[0]
    assert [f.file_id for f in post.new_files] == [FILE]
    assert post.spot == posts_db.SpotIn(file_id=FILE, anchor={"kind": "cells",
                                             "ranges": [{"range": "A1:B1"}]})
    chat.copy.assert_awaited_once_with(ME, WS, "a.csv")
    chat.discard.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_spot_is_a_message_of_its_own_on_a_file_of_the_chat(chat):
    anchor = {"kind": "text", "quote": "capex up 12%"}
    body = ThreadPostIn.model_validate({"text": "this?", "spot": {"file_id": FILE, "anchor": anchor}})
    with patch.object(posts_db, "write_post", AsyncMock(return_value=_written())) as write:
        await service.post_as_member(ME, THREAD, body)
    post = write.await_args.args[0]
    assert post.spot == posts_db.SpotIn(file_id=FILE, anchor=anchor)
    assert post.parent_id is None


@pytest.mark.asyncio
async def test_a_spot_on_a_file_that_is_no_uuid_is_a_file_of_another_chat(chat):
    body = ThreadPostIn.model_validate(
        {"text": "this?", "spot": {"file_id": "nope", "anchor": {"kind": "text", "quote": "x"}}}
    )
    with patch.object(posts_db, "write_post", AsyncMock()) as write:
        with pytest.raises(HTTPException) as e:
            await service.post_as_member(ME, THREAD, body)
    assert (e.value.status_code, e.value.detail["type"]) == (409, "spot_file_elsewhere")
    write.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "written, status, type_",
    [("held_bytes", 409, "files_held_full"), ("spot_file_not_found", 409, "spot_file_elsewhere")],
)
async def test_a_refused_post_deletes_the_files_stored_for_it(chat, written, status, type_):
    body = ThreadPostIn.model_validate({"workspace_file": {"path": "a.csv"}})
    with patch.object(posts_db, "write_post", AsyncMock(side_effect=posts_db.PostRefused(written))):
        with pytest.raises(HTTPException) as e:
            await service.post_as_member(ME, THREAD, body)
    assert (e.value.status_code, e.value.detail["type"]) == (status, type_)
    chat.discard.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_retried_send_finds_its_post_before_any_file_is_read(chat):
    body = ThreadPostIn.model_validate({"workspace_file": {"path": "a.csv"}, "request_key": "k-1"})
    with patch.object(posts_db, "by_request_key", AsyncMock(return_value=_written().row)):
        posted = await service.post_as_member(ME, THREAD, body)
    assert not posted.created
    chat.copy.assert_not_awaited()


@pytest.fixture
def bot_may():
    with (
        patch.object(service, "get_thread_auth_meta", AsyncMock(
            return_value=thread_row(workspace_id=WS, group_chat=True, user_id="shared-x"))),
        patch.object(service.seats, "seat_of", AsyncMock(return_value=Seat("org"))),
        patch.object(service, "_publish", AsyncMock()),
    ):
        yield


@pytest.mark.asyncio
async def test_a_bots_retried_call_returns_its_post_before_reading_files(bot_may):
    with (
        patch.object(posts_db, "by_request_key", AsyncMock(return_value=_written().row)),
        patch.object(stored_files, "bot_files", AsyncMock()) as read,
    ):
        posted = await service.write_bot_post(
            GroupBot(BOT, ME, "w-bot"), THREAD, "here", request_key="call-1", files=["out/a.csv"]
        )
    assert not posted.created
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_bots_files_come_from_where_its_turn_runs_and_go_if_refused(bot_may):
    with (
        patch.object(posts_db, "by_request_key", AsyncMock(return_value=None)),
        patch.object(stored_files, "bot_files", AsyncMock(return_value=READ)) as read,
        patch.object(stored_files, "store", AsyncMock(
            return_value=[posts_db.NewFile(FILE, "a.csv", "text/csv", 3, object_key="k")]
        )),
        patch.object(stored_files, "discard", AsyncMock()) as discard,
        patch.object(posts_db, "write_post",
                     AsyncMock(side_effect=posts_db.PostRefused("parent_not_found"))),
    ):
        with pytest.raises(service.BotMayNotPost) as e:
            await service.write_bot_post(
                GroupBot(BOT, ME, "w-bot"), THREAD, "here", request_key="c", files=["out/a.csv"]
            )
    assert e.value.reason == "message_not_found"
    read.assert_awaited_once_with(ME, "w-bot", ["out/a.csv"])
    discard.assert_awaited_once()


# -- a page and a save ---------------------------------------------------------------


@pytest.fixture
def one_file():
    row = {"file_id": FILE, "name": "brief.html", "mime_type": "text/html", "size": 20,
           "object_key": None, "has_content": True}
    with (
        patch.object(post_files, "_file", AsyncMock(return_value=row)),
        patch.object(post_files, "_file_of", AsyncMock(return_value=row)),
        patch.object(stored_files.files_db, "file_content",
                     AsyncMock(return_value=b"<html><head></head><body>hi</body></html>")),
    ):
        yield row


@pytest.mark.asyncio
async def test_a_page_opens_with_the_bridge_and_an_etag_naming_it(one_file):
    page = await post_files.page(ME, THREAD, POST, FILE, "comments")
    assert page.content.startswith(b"<html><head><") and b"<script>" in page.content
    assert page.etag.startswith(f'"{FILE}.') and page.etag.endswith('"')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, status, type_",
    [
        ({"name": "deck.pdf"}, 409, "not_a_page"),
        ({"size": post_files.PAGE_MAX_BYTES + 1}, 413, "too_large"),
    ],
)
async def test_only_a_page_within_its_cap_opens_as_one(one_file, change, status, type_):
    one_file.update(change)
    with pytest.raises(HTTPException) as e:
        await post_files.page(ME, THREAD, POST, FILE, "view")
    assert (e.value.status_code, e.value.detail["type"]) == (status, type_)


@pytest.mark.asyncio
async def test_a_page_not_in_utf8_opens_as_it_is(one_file):
    with patch.object(stored_files.files_db, "file_content", AsyncMock(return_value=b"<html>\xff\xfe</html>")):
        with pytest.raises(HTTPException) as e:
            await post_files.page(ME, THREAD, POST, FILE, "view")
    assert e.value.detail["type"] == "not_text"


def test_a_save_never_writes_over_a_file_and_takes_the_same_bytes_as_it(tmp_path):
    """The script the save runs on the computer, run here in a shell."""
    (tmp_path / "deck.pdf").write_bytes(b"old")
    (tmp_path / "deck (2).pdf").symlink_to("/etc/hosts")
    taken = []
    for n, data in enumerate([b"new", b"new", b"newer"]):
        temp = tmp_path / f".t{n}.saving"
        temp.write_bytes(data)
        out = subprocess.run(
            ["sh", "-c", placing._save_script(str(temp), str(tmp_path), "deck.pdf")],
            capture_output=True, text=True, check=True,
        )
        assert not temp.exists()
        taken.append(out.stdout)
    # A second try with the same bytes is the same file, not another copy.
    assert taken == ["deck (3).pdf", "deck (3).pdf", "deck (4).pdf"]
    assert (tmp_path / "deck.pdf").read_bytes() == b"old"
    assert (tmp_path / "deck (3).pdf").read_bytes() == b"new"


def test_a_save_that_fails_midway_leaves_nothing_behind(tmp_path):
    """As on a full disk: one name tried, and no empty file under it."""
    out = subprocess.run(
        ["sh", "-c", placing._save_script(str(tmp_path / "gone"), str(tmp_path), "deck.pdf")],
        capture_output=True, text=True,
    )
    assert out.returncode == 5 and out.stdout == ""
    assert list(tmp_path.iterdir()) == []


def test_a_folder_that_takes_no_new_file_is_not_a_name_taken(tmp_path):
    """Every name is free and none can be made: exit 5, which is tried again
    later, not 4, which is not."""
    folder = tmp_path / "full"
    folder.mkdir()
    temp = tmp_path / ".t.saving"
    temp.write_bytes(b"new")
    folder.chmod(0o500)
    try:
        out = subprocess.run(
            ["sh", "-c", placing._save_script(str(temp), str(folder), "deck.pdf")],
            capture_output=True, text=True,
        )
    finally:
        folder.chmod(0o700)
    assert out.returncode == 5 and out.stdout == "" and not temp.exists()


@pytest.mark.parametrize(
    "name, saved",
    [("deck.pdf", "deck.pdf"), ("../../x.sh", "x.sh"), (".env", "env"), ("a\\b.txt", "b.txt"),
     ("..", "file")],
)
def test_a_saved_name_is_one_visible_part(name, saved):
    assert placing._save_name(name) == saved


@pytest.mark.asyncio
async def test_a_save_while_the_computer_is_off_is_refused_as_an_upload(one_file):
    stopped = {**WORKSPACE, "status": "stopped"}
    with (
        patch.object(post_files, "reach_chat",
                     AsyncMock(return_value=(WS, Access("shared-x")))) as reach,
        patch.object(placing, "reached_workspace_on_computer",
                     AsyncMock(return_value=(stopped, Access("shared-x")))),
        patch.object(placing, "acquire_sandbox_to_change") as acquire,
    ):
        with pytest.raises(HTTPException) as e:
            await post_files.save(ME, THREAD, POST, FILE)
    assert e.value.status_code == 409 and "Cannot upload files" in e.value.detail
    acquire.assert_not_called()
    # The chat is reached once for the save and its file.
    reach.assert_awaited_once()


def _claimed(attempts: int = 1) -> dict:
    return {"file_id": FILE, "post_id": POST, "name": "deck.pdf", "workspace_id": WS,
            "holder_id": "u-holder", "org_id": "org", "thread_id": THREAD, "parent_id": None,
            "place_attempts": attempts}


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["name_not_allowed", "name_taken", "file_not_found"])
async def test_a_file_the_folder_refuses_for_good_is_not_tried_again(why):
    """Only a member's Save places it then; the sweep gives up at once."""
    refused = HTTPException(status_code=409, detail={"type": why, "message": "no"})
    with (
        patch.object(placing, "put_in_folder", AsyncMock(side_effect=refused)),
        patch.object(placing.files_db, "retry_unplaced", AsyncMock()) as retry,
    ):
        await placing._place(_claimed())
    retry.assert_awaited_once_with(FILE, None)


@pytest.mark.asyncio
async def test_a_file_that_keeps_failing_is_given_up_after_its_last_try():
    with (
        patch.object(placing, "put_in_folder", AsyncMock(side_effect=OSError("down"))),
        patch.object(placing.files_db, "retry_unplaced", AsyncMock()) as retry,
    ):
        await placing._place(_claimed(1))
        await placing._place(_claimed(placing.files_db.PLACE_ATTEMPTS_MAX))
    assert retry.await_args_list[0].args[1] == placing._RETRY_STEP
    assert retry.await_args_list[1].args == (FILE, None)


@pytest.mark.asyncio
async def test_the_sweep_claims_one_file_at_a_time():
    claims = [_claimed(), _claimed(), None]
    with (
        patch.object(placing.files_db, "claim_unplaced", AsyncMock(side_effect=claims)) as claim,
        patch.object(placing, "_place", AsyncMock()) as place,
    ):
        await placing.place_post(POST)
    assert place.await_count == 2
    assert claim.await_args.kwargs == {"post_id": POST}


# -- what the bot reads -------------------------------------------------------------


def _carried(file_id: str, size: int = 10, **more) -> dict:
    return {
        "file_id": file_id, "post_id": POST, "name": f"{file_id}.pdf",
        "mime_type": "application/pdf", "size": size, "source_path": None, "bots_own": False,
        "copied_path": None, "copied_workspace": None, "carried_from": "parent", "number": 9, **more,
    }


def test_a_call_copies_up_to_ten_files_and_fifty_mb_of_others():
    rows = [
        _carried("own", 2**30, carried_from="own"),
        _carried("mine", bots_own=True, source_path="out/mine.pdf"),
        _carried("there", copied_path="work/uploads/there.pdf", copied_workspace="w-bot"),
        _carried("elsewhere", copied_path="work/uploads/e.pdf", copied_workspace="w-other"),
        *[_carried(f"f{n}") for n in range(9)],
    ]
    plan = mention.plan(rows, "w-bot")
    assert [r["file_id"] for r in plan.own] == ["mine"]
    assert [r["file_id"] for r in plan.there] == ["there"]
    # Ten in all, the call's own and those copied before among them; the
    # call's own counts toward ten, not toward the bytes of others.
    assert [r["file_id"] for r in plan.place] == [
        "own", "elsewhere", *[f"f{n}" for n in range(7)]
    ]
    assert [r["file_id"] for r in plan.named] == ["f7", "f8"]
    cap = bot_copies.CARRIED_EXTRA_BYTES
    plan = mention.plan([_carried("big", cap - 15), _carried("over", 20), _carried("fits", 15)], None)
    assert [r["file_id"] for r in plan.place] == ["big", "fits"]
    assert [r["file_id"] for r in plan.named] == ["over"]


def _report(**more) -> MentionReport:
    return MentionReport(
        kind="mention", thread_id=THREAD, thread_handle="tsmc-4821", thread_title="TSMC",
        workspace_id=WS, workspace_name="Semis", post_id=POST, number=15, sender_name="Alan",
        text="is this right?", **more,
    )


def test_a_call_from_a_spot_shows_the_place_and_answers_in_its_comments():
    spot = mention.SpotShown("deck.pdf", {"kind": "text", "quote": "capex up 12%"})
    files = mention.Carried(
        there=[_carried("there", name="q3.xlsx", copied_path="work/uploads/q3_ab.xlsx")],
        own=[_carried("mine", name="model.xlsx", bots_own=True, source_path="out/model.xlsx")],
        named=[
            _carried("over", name="extra.csv", past="count", number=14),
            _carried("more", name="more.csv", past="bytes", number=14),
            _carried("huge", name="huge.zip", past="large", number=14),
        ],
    )
    text = mention.mention_text(
        _report(parent_post_id=POST, parent_number=12, spot_post_id="p-14", spot_number=14),
        history.Pushed(("#12 [x] the message",)), one_answer=False, user="Alan", spot=spot, files=files,
    )
    assert "comment #15 on message #12, about a place in a file (<spot>)," in text
    assert "answer there with send_message and target group:tsmc-4821#14." in text
    assert "`la groups read group:tsmc-4821#12` reads every comment" in text
    assert (
        f'{mention.CARRIED_THERE} "q3.xlsx" at work/uploads/q3_ab.xlsx; "model.xlsx" at '
        f"out/model.xlsx ({mention.CARRIED_OWN})."
    ) in text
    assert (
        f'{mention.CARRIED_NAMED} "extra.csv", "more.csv", "huge.zip" '
        "(`la groups get group:tsmc-4821#14`)."
    ) in text
    assert '<spot file="deck.pdf">\n<anchor kind="text">' in text
    assert text.index("</group_chat_messages>") < text.index("<spot ") < text.index("<mention>\n")


def test_a_message_that_opened_a_spot_is_answered_in_its_comments():
    spot = mention.SpotShown("brief.html", {"kind": "element", "label": "Revenue chart"})
    text = mention.mention_text(
        _report(spot_post_id=POST, spot_number=12), history.Pushed(), one_answer=False,
        user="Alan", spot=spot,
    )
    assert "message #15, about a place in a file (<spot>)," in text
    assert "target group:tsmc-4821#12." in text


def test_a_spot_message_is_marked_with_its_file_and_words():
    row = {"spot_root_id": "p-14", "spot_opens": True, "spot_file_name": "deck.pdf",
           "spot_anchor": {"kind": "text", "quote": "capex\nup 12%", "label": "Guidance"}}
    assert history.spot_mark(row) == '[on deck.pdf: "capex up 12%"]'
    assert history.spot_mark({**row, "spot_anchor": {"kind": "named", "label": "Fig 3"}}) == (
        '[on deck.pdf: "Fig 3"]'
    )
    assert history.spot_mark({**row, "spot_file_name": None, "spot_anchor": {}}) == "[on a file]"
    assert history.spot_mark({"spot_root_id": None}) is None
    # A comment under the message that opened it carries no mark of its own.
    assert history.spot_mark({**row, "spot_opens": False}) is None
