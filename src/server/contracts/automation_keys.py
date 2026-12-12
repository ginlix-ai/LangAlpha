"""Stored names of an automation that more than one layer reads.

Zero imports, so the database layer reads them as the models and services do.
"""

#: The ``metadata`` key naming the thread an automation was saved from, the
#: conversation its runs may report to and its stop notice reaches.
SAVED_FROM_THREAD_KEY = "saved_from_thread_id"
