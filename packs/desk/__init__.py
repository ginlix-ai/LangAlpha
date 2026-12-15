"""Desk: the trader's board of open plans.

Every trade plan the agent writes is recorded here in structure (instrument,
bias, the window it holds for, and each setup's entry, stop, targets and what
voids it), so the Desk page can show it against the live price, and the next
plan on the same instrument replaces it. A pack in a root of its own
(``packs/``), imported as ``src.packs.desk`` like any pack.
"""
