"""Institutional: Goldman Sachs Marquee and Bloomberg as data connectors.

A pack in a root of its own (``packs/``), imported as ``src.packs.institutional``
like any pack. It carries no code the server runs, only two plugin bundles in
its own ``plugins/`` folder: Marquee's data server, which runs on the computer
like the market-data servers, and the Bloomberg server, which the egress relay
dials at the bridge (``bloomberg_bridge/``) beside a Bloomberg Terminal. A
deployment runs it by naming the root in ``pack_roots`` and the pack in
``packs``; leaving them out removes both servers and every line of theirs from
the prompt. ``README.md`` has the setup.
"""
