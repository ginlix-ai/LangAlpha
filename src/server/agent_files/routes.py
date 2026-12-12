"""The routes that serve the user's database rows to the agent as files.

Each answers for one folder under the computer root: the user's profile,
automation and subagent files, their chat-app settings, and their Drive.
"""

from __future__ import annotations

from typing import Any

from harness.agent.parts import RouteBuild
from harness.core.paths import SandboxLayout
from harness.core.sandbox.livefs_mount import CallContext
from src.server.agent_files.automations import AutomationsBackend
from src.server.agent_files.channels import ChannelsBackend
from src.server.agent_files.db_json_route import DbJsonRoute
from src.server.agent_files.drive import (
    MEMOS_ARE_DRIVE_FILES,
    DriveRoute,
    NothingHere,
    drive_service,
)
from src.server.agent_files.subagents import SubagentsBackend
from src.server.agent_files.user_data import UserDataBackend

# The routes that serve the user's database rows as files, one per directory
# of ``USER_DATA_DIRS``.
USER_DATA_ROUTES = (UserDataBackend, AutomationsBackend, SubagentsBackend)


def route_for(path: str) -> type[DbJsonRoute] | None:
    """The route serving ``path`` (relative to the sandbox root), if it may
    be one of the user's data files, whether or not one is there."""
    directory, _, name = path.rpartition("/")
    return next(
        (r for r in USER_DATA_ROUTES if r.directory == directory and r.file_named(name) is not None),
        None,
    )


def file_routes(build: RouteBuild) -> tuple[Any, ...]:
    """The routes a build's gates let it have, and the Drive's refusal where
    it has no Drive. A shared workspace's holder has the knowledge bases it
    reads, which is all the Drive's service lets it reach."""
    gates, root = build.gates, build.sandbox_root
    routes: list[Any] = []
    if gates.user_data:
        routes.extend(
            route(
                user_id=build.user_id,
                call=build.call or CallContext(),
                sandbox_backend=build.sandbox,
                root_prefix=f"{root}/{route.directory}/",
            )
            for route in USER_DATA_ROUTES
        )

    if gates.channels:
        routes.append(
            ChannelsBackend(
                user_id=build.user_id,
                call=build.call or CallContext(),
                sandbox_backend=build.sandbox,
                root_prefix=f"{root}/{ChannelsBackend.directory}/",
            )
        )

    drive_prefix = f"{root}/{SandboxLayout.DRIVE_DIR}/"
    if gates.drive or gates.knowledge:
        assert build.user_id is not None
        routes.append(
            DriveRoute(
                service=drive_service(),
                user_id=build.user_id,
                sandbox_backend=build.sandbox,
                root_prefix=drive_prefix,
                call=build.call,
            )
        )
    if gates.drive:
        # Memos were read from this folder before they were Drive files, and
        # an epoch frozen then (``MemoRef``) still points its thread at it.
        routes.append(
            NothingHere(
                root_prefix=f"{root}/{SandboxLayout.USER_DIR}/memo/",
                why=MEMOS_ARE_DRIVE_FILES,
            )
        )
    elif not gates.knowledge:
        # A write here would make a real folder where the Drive's link goes.
        routes.append(NothingHere(root_prefix=drive_prefix))
    return tuple(routes)
