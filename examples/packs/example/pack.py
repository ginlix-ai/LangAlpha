"""What the sample adds."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from src.packs import HttpPart, Pack, ServerPart, TurnIds
from src.packs.example.agent import AGENT

if TYPE_CHECKING:
    from src.server.pack_api.relay import (
        ArgumentSource,
        AudienceSource,
        CallerValue,
        CredentialKind,
    )
    from src.server.pack_api.commands import CommandOutboxTaker
    from src.server.pack_api.connectors import ConnectorFamily
    from src.server.pack_api.user_data import UserData


def _http() -> HttpPart:
    from src.packs.example.notes import router as notes
    from src.packs.example.routes import router

    return HttpPart(routers=(router, notes))


def _user_data() -> UserData:
    from src.packs.example.user_data import ExampleUserData

    return ExampleUserData()


def _connector_families() -> tuple[ConnectorFamily, ...]:
    from src.packs.example.library import Library

    return (Library(),)


def _credential_kinds() -> Mapping[str, CredentialKind]:
    from src.packs.example.credential import READER

    return {"example_reader": READER}


def _argument_sources() -> Mapping[str, ArgumentSource]:
    from src.packs.example.tenant import TENANT

    return {"example_tenant": TENANT}


def _audience_sources() -> Mapping[str, AudienceSource]:
    from src.packs.example.audience import ROLES

    return {"example_roles": ROLES}


def _command_outbox() -> Mapping[str, CommandOutboxTaker]:
    from src.packs.example.found_pages import KIND, FoundPagesOutbox

    return {KIND: FoundPagesOutbox()}


def _turn_inputs(ids: TurnIds) -> Any:
    """The turn the tool records on an item it adds."""
    from src.packs.example.reading_list import AddedIn

    return AddedIn(thread_id=ids.thread_id, turn_index=ids.turn_index)


def _caller_values() -> Mapping[str, CallerValue]:
    from src.packs.example.caller import TENANT_NAME

    return {"example_tenant_name": TENANT_NAME}


PACK = Pack(
    name="example",
    agent=AGENT,
    server=ServerPart(
        http=_http,
        user_data=_user_data,
        connector_families=_connector_families,
        credential_kinds=_credential_kinds,
        argument_sources=_argument_sources,
        audience_sources=_audience_sources,
        caller_values=_caller_values,
        turn_inputs=_turn_inputs,
        # ``tool.NAME``: what the user saves to read is theirs, so a chat they
        # share shows that a page was saved and not which.
        private_tools=("AddReadingItem",),
        # The pages a handed-off command's job found, for its report; the
        # agent part reads them back for a call that saw its job end.
        command_outbox=_command_outbox,
        # ``user_data.READING_LIST_FILE``, spelled out so the pack loads
        # without it.
        profile_files=("reading_list.json",),
        # ``accounts.ENROLLED``: the readers the operator enrolls keep the
        # address their tenant knows them by.
        auth_providers=("example_enrolled",),
    ),
)
