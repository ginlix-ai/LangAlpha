"""A thread's usage as the chat composer's bar and its breakdown read it.

Every figure sums the thread's ``conversation_usages`` rows, cut turns and
failed attempts included, so it agrees with the token totals the thread's
status carries. In a shared thread tokens count every member's turns, and
costs, payers and tool and data calls only the reader's own.
"""

from pydantic import BaseModel

#: Who paid for a model call: ``platform`` (the platform's key), ``byok`` (the
#: user's own key) or ``oauth`` (the user's own plan, Claude Code among them),
#: or ``member`` for another member's call in a shared thread, whose payer and
#: cost are not the reader's to see. A plain string, so a payer a later writer
#: adds reads rather than fails.
BillingType = str


class ThreadUsageTokens(BaseModel):
    """``input`` is fresh input only: a call's input less what it read from
    cache (``cached``) and what it wrote to cache (``cache_write``). ``total``
    counts input whole, as the thread's status does."""

    input: int
    cached: int
    cache_write: int
    output: int
    total: int


class ThreadUsageModel(BaseModel):
    model: str
    billing_type: BillingType
    tokens: int
    list_value_usd: float
    # Each row's model credits shared among its platform calls by list cost,
    # so the models add up to ``model_credits``. Zero for a call the user's
    # own key or plan paid.
    charged_credits: float


class ThreadUsageService(BaseModel):
    name: str
    count: int


class ThreadUsageTools(BaseModel):
    charged_credits: float
    services: list[ThreadUsageService]


class ThreadUsageVendorCall(BaseModel):
    tool: str
    count: int


class ThreadUsageVendor(BaseModel):
    """Paid data calls the agent's code made on one vendor account the
    deployment holds. ``units`` are the vendor's own credits, which its rows
    count; ``calls`` come from the relay's ledger, so a call that ran with no
    thread known is charged here but not listed."""

    vendor: str
    label: str
    units: int
    charged_credits: float
    calls: list[ThreadUsageVendorCall]


class ThreadUsageSubagent(BaseModel):
    """One subagent task across all its rounds. ``charged_credits`` counts its
    tool charges too."""

    task_id: str
    description: str | None
    subagent_type: str | None
    tokens: int
    charged_credits: float
    list_value_usd: float
    billing_types: list[BillingType]


class ThreadUsageResponse(BaseModel):
    """``charged_credits`` is what the thread's rows charged, at the rate each
    was written with, and ``model_credits`` the part of it their model calls
    took. ``list_value_usd`` prices every call at list whoever paid, so it
    also values the calls the user's own keys and plans covered."""

    thread_id: str
    tokens: ThreadUsageTokens
    charged_credits: float
    model_credits: float
    list_value_usd: float
    credits_per_usd: float
    models: list[ThreadUsageModel]
    tools: ThreadUsageTools
    data_calls: list[ThreadUsageVendor]
    subagents: list[ThreadUsageSubagent]
