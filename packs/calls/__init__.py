"""Calls: the meeting agent, the call calendar, the earnings-call summarizer
and briefings.

A pack in a root of its own (``packs/``), imported as ``src.packs.calls``
like any pack. It reaches the server only through ``src/server/pack_api`` and
the harness through its public modules. A deployment runs it by naming the
root in ``pack_roots`` and the pack in ``packs``; leaving them out removes it.
"""
