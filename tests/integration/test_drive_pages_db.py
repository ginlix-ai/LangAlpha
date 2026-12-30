"""How far an HTML page in the Drive reads, over a real one: its space, for as
long as whoever opened it reaches it, or, where it came in a copy saved from
someone's link, that copy alone."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

from types import SimpleNamespace

import pytest

from src.server.database.drive import spaces, writes
from src.server.database.drive import trash as trash_rows
from src.server.services import drive_page_grants, features
from src.server.services.account_contract import Account, Org, Team
from src.server.services.drive import content_bytes
from src.server.services.drive import service as drive
from tests.integration.drive_helpers import (  # noqa: F401
    LIMITS, mark_from_link, person_of, ref_of, save_text, space,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

ORG, TEAM = Org("org-a", "Acme"), Team("t-1", "Research", "member")


@pytest.fixture(autouse=True)
def world(monkeypatch):
    """What the account service says of the page's viewer."""
    state = SimpleNamespace(on=True, suspended=False, teams=(TEAM,))

    async def enabled(user_id):
        return state.on

    async def read_standing(user_id, **_):
        return SimpleNamespace(suspended=state.suspended, account=Account())

    async def org_member(user_id):
        return SimpleNamespace(org=ORG, account=Account(org=ORG, teams=state.teams))

    monkeypatch.setattr(drive_page_grants, "read_standing", read_standing)
    monkeypatch.setattr(drive_page_grants._CODEC, "_key", b"k" * 32)
    monkeypatch.setattr(drive, "enabled", enabled)
    monkeypatch.setattr(features, "org_member", org_member)
    return state


async def _site(space, by=None):
    async def save(path, text):
        ref, data = ref_of(text)
        async with writes.locked(space.space_id, LIMITS) as tx:
            return await tx.save(path, ref, by or person_of(space), data=data)

    for path, text in (
        ("Q3/assets/style.css", "a{}"), ("Q3/assets/a b.png", "png"), ("Q3/data.csv", "1"),
        ("Other.txt", "other"),
    ):
        await save(path, text)
    return await save("Q3/page.html", "page")


async def _opened(space, viewer: str, path: str = "Q3/page.html") -> str:
    """The grant the page is framed under."""
    page, _ = await drive.content(space, path)
    prefix, _ = await drive_page_grants.mint_page_grant(space, viewer, page)
    return prefix.removeprefix(drive_page_grants.PAGE_ROUTE).rstrip("/")


async def _read(grant: str, path: str, seq: int | None = None) -> bytes | None:
    opened = await drive_page_grants.page_file(grant, path, seq)
    return None if opened is None else await content_bytes.read_range(opened[1], 0, opened[1].size)


async def _move(space, src: str, dst: str) -> None:
    async with writes.locked(space.space_id, LIMITS) as tx:
        await tx.move(src, dst)


async def test_a_page_of_the_spaces_own_reads_the_space(space):
    await _site(space)
    grant = await _opened(space, space.user_id)
    assert await _read(grant, "Q3/assets/a b.png") == b"png"
    # A Drive tells no case apart.
    assert await _read(grant, "q3/DATA.csv") == b"1"
    assert await _read(grant, "Other.txt") == b"other"
    for path in ("Q3/../Other.txt", "Q3", "Q3/", "", "/", "Q3/none.png", "Q3/\x00"):
        assert await _read(grant, path) is None, path


async def test_it_reads_a_file_as_it_is_now_and_an_older_page_as_it_was(space):
    await _site(space)
    grant = await _opened(space, space.user_id)
    await save_text(space, "Q3/data.csv", "2")
    await save_text(space, "Q3/page.html", "page 2")
    assert await _read(grant, "Q3/data.csv") == b"2"
    assert await _read(grant, "Q3/page.html", 1) == b"page"
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.trash(tx, "Q3/data.csv", person_of(space), None, False)
    assert await _read(grant, "Q3/data.csv") is None
    assert await _read(grant, "Q3/assets/style.css") == b"a{}"


async def test_it_ends_with_the_viewers_reach_of_the_space(space, world):
    team = await spaces.team_space(ORG.id, TEAM.id, TEAM.name)
    await _site(team, by=person_of(space))
    grant = await _opened(team, "a-teammate")
    assert await _read(grant, "Q3/data.csv") == b"1"
    world.teams = ()
    assert await _read(grant, "Q3/data.csv") is None
    world.teams = (TEAM,)
    world.suspended = True
    assert await _read(grant, "Q3/data.csv") is None
    world.suspended, world.on = False, False
    assert await _read(grant, "Q3/data.csv") is None


async def test_a_page_from_a_link_reads_its_copy_alone_wherever_that_goes(space):
    await _site(space)
    await mark_from_link(space, "Q3")
    grant = await _opened(space, space.user_id)
    assert await _read(grant, "Q3/assets/style.css") == b"a{}"
    assert await _read(grant, "Other.txt") is None

    await _move(space, "Q3", "Kept/Theirs")
    assert await _read(grant, "Kept/Theirs/data.csv") == b"1"
    assert await _read(grant, "Other.txt") is None

    # Out of its folder by itself, it is all there is of its copy.
    await _move(space, "Kept/Theirs/page.html", "page.html")
    assert await _read(grant, "page.html") == b"page"
    assert await _read(grant, "Kept/Theirs/data.csv") is None
    assert await _read(grant, "Other.txt") is None


@pytest.mark.parametrize("before", [True, False])
async def test_a_folder_that_takes_the_copys_place_as_it_reads_stays_unread(space, monkeypatch, before):
    await _site(space)
    await mark_from_link(space, "Q3")
    await save_text(space, "Private/data.csv", "secret")
    grant = await _opened(space, space.user_id)
    content = drive.content

    async def swapped(*args, **kw):
        if not before:
            found = await content(*args, **kw)
        await _move(space, "Q3", "Kept")
        await _move(space, "Private", "Q3")
        return await content(*args, **kw) if before else found

    monkeypatch.setattr(drive, "content", swapped)
    read = await _read(grant, "Q3/data.csv")
    # The copy's own file went with it, so what was read of it is still the page's.
    assert read is None if before else read == b"1"


async def test_a_copy_saved_inside_another_reads_itself_alone(space):
    await _site(space)
    await mark_from_link(space, "Q3")
    await save_text(space, "Q3/B/page.html", "b")
    await save_text(space, "Q3/B/b.css", "b{}")
    await mark_from_link(space, "Q3/B")
    grant = await _opened(space, space.user_id, "Q3/B/page.html")
    assert await _read(grant, "Q3/B/b.css") == b"b{}"
    assert await _read(grant, "Q3/data.csv") is None


async def test_a_persons_own_page_in_a_copys_folder_still_reads_the_space(space):
    await _site(space)
    await mark_from_link(space, "Q3")
    await save_text(space, "Q3/mine.html", "mine")
    assert await _read(await _opened(space, space.user_id, "Q3/mine.html"), "Other.txt") == b"other"
    # What is put beside a saved page is for that page.
    assert await _read(await _opened(space, space.user_id), "Q3/mine.html") == b"mine"


async def test_a_page_gone_from_the_drive_opens_nothing(space):
    await _site(space)
    grant = await _opened(space, space.user_id)
    async with writes.locked(space.space_id, LIMITS) as tx:
        await trash_rows.trash(tx, "Q3/page.html", person_of(space), None, False)
    assert await _read(grant, "Q3/data.csv") is None
