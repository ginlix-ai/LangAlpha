"""Checks: a cheap look taken outside any turn, to decide whether to start one.

``look.look`` takes one and never raises but for a cancel. It knows nothing of
what asked for it: a wakeup today (``wakeups/check_job.py``), which charges it
and decides what its verdict starts.
"""

#: The replies a checker may take, the last for its answer: where the check
#: names no number, and the most one may name.
STEPS_DEFAULT, STEPS_MAX = 8, 20
