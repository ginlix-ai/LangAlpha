"""Who a use of a computer leaves behind it, which decides how long it then
stays up (``services/idle_policy.py``) and which stamps the use moves
(``database/sql_fences.activity_stamp``)."""

from typing import Literal

ComputerUse = Literal["person", "warm", "unattended"]
