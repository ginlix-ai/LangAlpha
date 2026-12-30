"""``make check``: the unit tests a change can affect, one suite at a time on a
machine. ``__main__`` runs them, ``testmap`` chooses them with what
``values`` knows of the code, and ``recorder`` is the pytest plugin that writes
down what the choice needs."""
