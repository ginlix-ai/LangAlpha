"""What the sample adds."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from src.packs import HttpPart, Pack, ServerPart
from src.packs.example.agent import AGENT

if TYPE_CHECKING:
    from src.server.pack_api.relay import CredentialKind
    from src.server.pack_api.user_data import UserData


def _http() -> HttpPart:
    from src.packs.example.routes import router

    return HttpPart(routers=(router,))


def _user_data() -> UserData:
    from src.packs.example.user_data import ExampleUserData

    return ExampleUserData()


def _credential_kinds() -> Mapping[str, CredentialKind]:
    from src.packs.example.credential import READER

    return {"example_reader": READER}


PACK = Pack(
    name="example",
    agent=AGENT,
    server=ServerPart(
        http=_http,
        user_data=_user_data,
        credential_kinds=_credential_kinds,
        # ``user_data.READING_LIST_FILE``, spelled out so the pack loads
        # without it.
        profile_files=("reading_list.json",),
    ),
)
