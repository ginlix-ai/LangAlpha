"""The folder a team's space appears as: its name as a slug, then that with
the start of its id, then with a digest of the id."""

import hashlib

import pytest

from src.server.database.drive.spaces import team_folders


@pytest.mark.parametrize(
    ("name", "team_id", "folder"),
    [
        ("Research", "abcdef123456", "team-research"),
        ("  Equity Research / APAC!! ", "abcdef123456", "team-equity-research-apac"),
        ("研究部 2026", "abcdef123456", "team-研究部-2026"),
        ("Équipe Été", "abcdef123456", "team-équipe-été"),
        ("!!!", "abcdef123456", "team-abcdef12"),
        ("", "abcdef123456", "team-abcdef12"),
        (None, "abcdef123456", "team-abcdef12"),
    ],
)
def test_a_teams_folder_is_its_name_as_a_slug(name, team_id, folder):
    assert team_folders(name, team_id)[0] == folder


def test_a_folder_another_team_holds_takes_the_start_of_the_id():
    digest = hashlib.sha256(b"abcdef123456").hexdigest()[:16]
    assert team_folders("Research", "abcdef123456")[1:] == (
        "team-research.abcdef",
        f"team-research.{digest}",
    )


def test_ids_that_read_alike_as_slugs_end_on_folders_of_their_own():
    """``a_b``, ``a-b`` and ``a.b`` are three teams with one slug, so the
    last folder is from the id as given: a third team of one name still
    finds one, and a person in it still opens their Drive."""
    last = {team_folders("Research", team_id)[-1] for team_id in ("a_b", "a-b", "a.b")}
    assert len(last) == 3


def test_an_id_with_no_letters_still_names_a_folder():
    folders = team_folders(None, "___")
    assert len(set(folders)) == 3
    assert not any(f.endswith((".", "-")) for f in folders)


@pytest.mark.parametrize("name", ["research.abcdef", "Research abcdef", "research-abcdef123456", "a.b.c"])
def test_no_teams_name_takes_another_teams_fallback(name):
    """A team named to sit on another's fallbacks cannot: the fallbacks join
    the id with a dot, which no name's folder has, so the last, the id's
    digest, is always free and one team never takes down a person's Drive."""
    taken = team_folders(name, "999999999999")[0]
    assert "." not in taken
    assert taken not in team_folders("Research", "abcdef123456")[1:]


def test_a_long_name_keeps_the_folder_one_short_segment():
    folder = team_folders("x" * 500, "abcdef123456")[2]
    assert len(folder.encode()) < 255


_UUID = "0f8c2a1e-5b7d-4c3a-9e21-7d4f6b8a1c90"


@pytest.mark.parametrize(
    ("name", "team_id", "slug"),
    [
        ("x" * 500, _UUID, "x" * 60),  # ASCII: the character cap
        ("研究" * 100, _UUID, "研究" * 20 + "研"),  # three bytes each: 41 fit in 124
        ("𠀀" * 100, _UUID, "𠀀" * 31),  # four bytes each: 31 fit in 124
        ("a" + "𠀀" * 100, _UUID, "a" + "𠀀" * 30),  # a cut inside a letter drops it
        ("𠀀" * 100, "𠀀" * 100, "𠀀" * 31),  # an id of four-byte letters too
    ],
)
def test_every_folder_stays_one_segment_in_bytes(name, team_id, slug):
    """A path segment is at most 255 bytes, so the slug is capped in bytes
    as well as characters, and cut only between characters."""
    folders = team_folders(name, team_id)
    assert folders[0] == f"team-{slug}"
    assert all(len(f.encode()) <= 255 for f in folders)
