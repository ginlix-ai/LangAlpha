"""The user's profile folder: the base's files and the running packs', a pack
on disk that does not run still owning its names, and the clashes a load
refuses."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from ptc_agent.agent.backends.db_json_route import DbJsonFile, UserDataValidationError
from ptc_agent.agent.backends.user_data import UserDataBackend
from ptc_agent.core.sandbox.livefs_mount import CallContext
from src.packs import Pack, PackError, ServerPart
from src.server.services import profile_files

PREFIX = "/home/workspace/.agents/user/profile/"
BASE = ["preference.json", "user.json"]


class _Data:
    def __init__(self, files: dict[str, DbJsonFile]) -> None:
        self.files = files

    async def holds_any(self, user_id):
        return False

    async def activity(self, user_id):
        return ""

    def profile_files(self):
        return self.files


def _pack(name: str, files: dict[str, DbJsonFile]) -> Pack:
    return Pack(
        name=name,
        server=ServerPart(profile_files=tuple(files), user_data=lambda: _Data(files)),
    )


def _backend() -> UserDataBackend:
    sandbox = MagicMock()
    sandbox.normalize_path.side_effect = lambda p: p
    return UserDataBackend(
        user_id="user-1", call=CallContext(), sandbox_backend=sandbox, root_prefix=PREFIX
    )


def test_finances_files_join_the_base_in_the_folders_order(deploy):
    from src.packs.finance.profile_files import FILES

    deploy("finance")
    table = profile_files.profile_files()
    assert list(table) == ["portfolio.json", "watchlist.json", *BASE]
    assert table["portfolio.json"] is FILES["portfolio.json"]
    assert table["preference.json"] is profile_files.BASE_FILES["preference.json"]
    assert UserDataBackend.data_files == frozenset(table)


def test_a_name_the_folder_does_not_list_follows_in_pack_order(deploy):
    tides, moons = DbJsonFile(), DbJsonFile()
    deploy("tides", "moons", on_disk=[_pack("tides", {"tides.json": tides}), _pack("moons", {"moons.json": moons})])
    assert list(profile_files.profile_files()) == [*BASE, "tides.json", "moons.json"]


def test_with_no_pack_the_folder_holds_the_base_files_alone(without_finance):
    assert list(profile_files.profile_files()) == BASE
    assert sorted(UserDataBackend.files) == BASE


@pytest.mark.asyncio
async def test_finance_off_refuses_its_files_as_finances(without_finance):
    backend = _backend()
    path = f"{PREFIX}portfolio.json"
    said = f"{path} is not served here: it is the finance pack's, and this deployment does not run that pack."

    with pytest.raises(UserDataValidationError) as written:
        await backend.awrite_text(path, '{"holdings": []}')
    assert str(written.value) == f"schema_error:portfolio.json: {said}"
    with pytest.raises(UserDataValidationError) as mounted:
        await backend.awrite_versioned(path, '{"holdings": []}', None)
    assert str(mounted.value) == str(written.value)
    with pytest.raises(UserDataValidationError) as read:
        await backend.aread_range(f"{PREFIX}watchlist.json")
    assert "it is the finance pack's" in str(read.value)
    assert await backend.aedit_text(path, "a", "b") == {"success": False, "error": said}
    assert not backend.is_writable(path)
    # A name nothing declares is refused as before.
    with pytest.raises(UserDataValidationError) as other:
        await backend.awrite_text(f"{PREFIX}nope.json", "{}")
    assert "can't be created: this folder holds only preference.json / user.json" in str(other.value)


def test_finance_on_serves_its_files_and_refuses_nothing_as_unserved(deploy):
    deploy("finance")
    assert profile_files.unserved("portfolio.json") is None
    assert UserDataBackend.file_named("portfolio.json") is not None


def test_two_packs_adding_one_file_are_refused(deploy):
    # The second does not run, and still owns the name.
    deploy("tides", on_disk=[_pack("tides", {"tides.json": DbJsonFile()}), _pack("moons", {"tides.json": DbJsonFile()})])
    with pytest.raises(PackError, match="the packs 'tides' and 'moons' both add the profile file 'tides.json'"):
        profile_files.profile_files()


@pytest.mark.parametrize("name", ["user.json", "README.md"])
def test_a_pack_adding_a_base_file_is_refused(deploy, name):
    deploy("tides", on_disk=[_pack("tides", {name: DbJsonFile()})])
    with pytest.raises(PackError, match=f"the pack 'tides' adds the profile file '{name}', which is a base file"):
        profile_files.profile_files()


def test_a_pack_serving_other_files_than_it_names_is_refused(deploy):
    pack = Pack(
        name="tides",
        server=ServerPart(profile_files=("tides.json",), user_data=lambda: _Data({"ebb.json": DbJsonFile()})),
    )
    deploy("tides", on_disk=[pack])
    with pytest.raises(PackError, match="adds the profile files \\['tides.json'\\] and serves \\['ebb.json'\\]"):
        profile_files.profile_files()
