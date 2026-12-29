"""A thread's usage, and a bot's over all its threads, as the chat composer's
bar and its breakdown read them.

Every figure sums the thread's ``conversation_usages`` rows, cut turns and
failed attempts included, so it agrees with the token totals the thread's
status carries. In a shared thread tokens count every member's turns, and
costs, payers and tool and data calls only the reader's own.
"""

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field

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


#: What a web call did, whichever provider answered it.
WebCallKind = Literal["search", "pages", "images", "research", "other"]


class ThreadUsageService(BaseModel):
    name: str
    kind: WebCallKind
    count: int


class ThreadUsageTools(BaseModel):
    charged_credits: float
    services: list[ThreadUsageService]


class ThreadUsageVendorCall(BaseModel):
    """``tool`` is what the meter lists the call as (``Meter.listed_as``): the
    vendor's tool, or the channel (``reddit.search``) where one tool runs many.
    ``site`` is the channel's site (``reddit``), None for a plain tool."""

    tool: str
    site: Optional[str]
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


class ThreadUsageComputer(BaseModel):
    """How long a computer of one size was up while the thread worked, every
    member's turns included. Time only: what it cost, if anything, is not the
    thread's rows' to say."""

    resource_tier: str | None
    seconds: float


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


class UsageTotals(BaseModel):
    """``charged_credits`` is what the rows charged, at the rate each
    was written with, and ``model_credits`` the part of it their model calls
    took. ``list_value_usd`` prices every call at list whoever paid, so it
    also values the calls the user's own keys and plans covered."""

    tokens: ThreadUsageTokens
    charged_credits: float
    model_credits: float
    list_value_usd: float
    credits_per_usd: float
    models: list[ThreadUsageModel]
    tools: ThreadUsageTools
    data_calls: list[ThreadUsageVendor]
    computers: list[ThreadUsageComputer]


class ThreadUsageResponse(UsageTotals):
    thread_id: str
    subagents: list[ThreadUsageSubagent]


class UsageShare(BaseModel):
    """A part of a bot's usage, already in its totals."""

    tokens: int
    charged_credits: float
    own_value_usd: float = Field(
        description="What the reader's own keys and plans served, at list price; "
        "their provider billed it and it was not charged."
    )
    billing_types: list[BillingType] = Field(
        description="Who paid for the reader's own model calls in it."
    )


#: Which of a bot's threads come first: those last used, one with no usage yet by
#: when it was made, or those that used most.
BotUsageSort = Literal["recent", "tokens"]

#: How many of them one read names unless asked, and at most; the sums cover the rest.
BOT_THREADS_DEFAULT = 100
BOT_THREADS_MAX = 1000


class BotUsageConversation(UsageShare):
    thread_id: Optional[str]


class BotUsageThread(UsageShare):
    thread_id: str
    title: Optional[str]
    created_at: datetime
    last_at: Optional[datetime] = Field(
        description="When usage was last recorded on it; null for none yet."
    )
    can_open: bool = Field(description="False once its workspace is deleted.")


class BotUsageDeleted(UsageShare):
    """The bot's threads since deleted, named by nothing but their number."""

    thread_count: int


class BotUsageWork(UsageShare):
    """The share and ``thread_count`` cover every thread, those in ``deleted``
    and those past the limit asked for included."""

    thread_count: int
    threads: list[BotUsageThread] = Field(
        description="Those not deleted, in the order and up to the limit asked for."
    )
    deleted: BotUsageDeleted


class BotUsageResponse(UsageTotals):
    """All a bot has used: its own conversation, and every thread it or a
    thread of its handed work to, archived and deleted ones included.
    ``computers`` leaves out the deleted, whose turns went with them."""

    bot_id: str
    name: str
    conversation: BotUsageConversation
    handed_off: BotUsageWork
