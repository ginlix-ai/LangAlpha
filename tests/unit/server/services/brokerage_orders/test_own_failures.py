"""Every reason the app gives for stopping an order is worded for people too.

The ledger's sentence is written for the agent, so the web words the code
(``web/src/components/orders/failure.ts``). A code it does not know would show
the agent's sentence, in English, to everyone.
"""

import re
from pathlib import Path

ROOT = Path(__file__).parents[5]
WRITERS = (
    "src/packs/finance/database/order_attempts.py",
    "src/packs/finance/database/order_reconciliation.py",
    "src/packs/finance/order_governance.py",
    "src/server/services/brokerage_orders/robinhood.py",
    "src/server/services/egress/order_ledger.py",
    "src/server/services/orders/reconcile.py",
)
CODE = re.compile(r'(?:"code": |\bcode=|problem_code = |^TRADING_DISABLED = )"([a-z_]+)"', re.M)


def test_the_web_words_every_code_the_ledger_writes():
    written = {code for path in WRITERS for code in CODE.findall((ROOT / path).read_text())}
    web = (ROOT / "web/src/components/orders/failure.ts").read_text()
    worded = set(re.findall(r"^  ([a-z_]+): `", web, re.M))
    assert written == worded
