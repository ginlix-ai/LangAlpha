"""What the server adds to every agent a process builds, installed in one call
where the process starts."""

from __future__ import annotations


def install_agent_runtime() -> None:
    """Install the server's own agent part and the running packs' after it,
    then the server as the agents' host. Called once where a process that
    builds agents starts, before it loads its config, since the parts decide
    which subagents it may enable and which search engine it runs. A name
    two parts declare, the server's own or the packs', stops it before
    anything is installed, and a host that is refused leaves the parts that
    were installed before. Each agent profile a bot may run with is put
    together here too (``src.server.services.agent_profiles``), so a fault in
    one stops the process the same way."""
    from harness.agent import parts
    from harness.agent.host import install_host
    from src.packs import absent_agent_parts, agent_parts
    from src.server.agent_runtime.host import HOST
    from src.server.agent_runtime.part import RUNTIME
    from src.server.builtin import check_clashes
    from src.server.services.agent_profiles import declared_scopes

    check_clashes()
    before = parts.installed(), parts.absent()
    parts.install(
        (RUNTIME, *agent_parts()), absent=absent_agent_parts(), scopes=declared_scopes()
    )
    try:
        install_host(HOST)
    except BaseException:
        parts.install(before[0], absent=before[1])
        raise
