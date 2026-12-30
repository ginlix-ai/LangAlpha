"""
Additional context models for workflow execution.

Supports flexible context types that can be passed along with user queries.
Contexts are fetched, formatted, and appended to user messages before processing.
"""

from datetime import datetime
from uuid import UUID
from typing import Annotated, Any, Literal, Optional, List, Union
from chartkit.schema import Timeframe
from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    field_validator,
    model_validator,
)


class AdditionalContextBase(BaseModel):
    """Base model for additional context with type discrimination."""

    type: str = Field(..., description="Type of context (e.g., 'skills')")
    id: Optional[str] = Field(None, description="Resource identifier for fetching context")


class SkillContext(AdditionalContextBase):
    """Context requesting skill instructions to be loaded for the agent."""

    type: Literal["skills"] = "skills"
    name: str = Field(..., description="Skill name (e.g., 'onboarding')")
    instruction: Optional[str] = Field(
        None,
        description="Additional instruction for the skill (e.g., 'Help the user with first time onboarding')"
    )


class MultimodalContext(AdditionalContextBase):
    """Context providing an image, PDF, or arbitrary file attachment.

    The bytes come inline as ``data``, or were uploaded beforehand and are
    named by ``attachment_id`` (``POST /api/v1/attachments``). Chat channels
    and older clients send ``data``; the composer uploads first, so a large
    file never rides the message request.
    """

    type: Literal["image", "pdf", "file"] = "image"
    data: Optional[str] = Field(None, description="Base64 data URL (data:<mime>;base64,...)")
    attachment_id: Optional[UUID] = Field(
        None, description="An uploaded attachment's id, in place of data"
    )
    description: Optional[str] = Field(None, description="Filename or caption for the attachment")

    @model_validator(mode="after")
    def _one_source(self) -> "MultimodalContext":
        if (self.data is None) == (self.attachment_id is None):
            raise ValueError("an attachment takes exactly one of data or attachment_id")
        return self


class DirectiveContext(AdditionalContextBase):
    """Context injecting a directive inline with the user message via XML tags."""

    type: Literal["directive"] = "directive"
    content: str = Field(..., description="Directive text to inject inline with user message")
    this_try: bool = Field(
        False,
        description="The server's note for this try of the message, no part of what was sent",
    )


#: The ``widget_type`` of data a widget the agent drew sends with a message
#: (ShowWidget's ``sendPrompt(text, data)``), which the web app spells the same
#: (``SHOW_WIDGET_CONTEXT_TYPE``).
SENT_BY_WIDGET_TYPE = "chat.show_widget"

#: The ``widget_type`` of what the user did in a connector's page in the chat.
MCP_APP_TYPE = "chat.mcp_app"


class WidgetContext(AdditionalContextBase):
    """Context from a widget: a dashboard widget snapshot the user attached, or
    the data a ShowWidget widget sent with the message (``sent_by_widget``).

    Carries pre-rendered ``<widget-context>...</widget-context>`` markdown that
    is concatenated into a single ``<system-reminder>`` and appended to the last
    user message. Image bytes for chart-type widgets ride the existing
    ``MultimodalContext(type='image')`` channel — this model does not transport
    image data.
    """

    type: Literal["widget"] = "widget"
    widget_type: str = Field(..., description="Widget definition id (e.g., 'markets.chart')")
    widget_id: str = Field(..., description="Widget instance id (uuid) — stable across reflows")
    label: str = Field(..., description="Human-readable label for the snapshot (chip title)")
    text: str = Field(..., description="Pre-rendered <widget-context>...</widget-context> markdown")
    data: dict[str, Any] = Field(default_factory=dict, description="Structured raw payload for replay")
    captured_at: Optional[datetime] = Field(None, description="When the snapshot was taken (client clock)")
    description: Optional[str] = Field(None, description="Optional caption / freshness note")

    @model_validator(mode="before")
    @classmethod
    def _sent_by_widget_needs_no_text(cls, value: Any) -> Any:
        """What a ShowWidget widget sent may carry no data, and so no text:
        the server writes that block from ``data`` itself (``widget_context``),
        so a text-only send is still told apart from the user typing."""
        if (
            isinstance(value, dict)
            and value.get("widget_type") == SENT_BY_WIDGET_TYPE
            and value.get("text") is None
        ):
            return {**value, "text": ""}
        return value

    @field_validator("data", mode="before")
    @classmethod
    def _no_data_is_empty(cls, value: Any) -> Any:
        return {} if value is None else value

    @property
    def sent_by_widget(self) -> bool:
        """Whether a widget the agent drew sent this: the user's own input,
        not ambient context to weigh for relevance."""
        return self.widget_type == SENT_BY_WIDGET_TYPE


# Defensive cap on transported bars — a region selection should never need more
# than this many candles for the agent to reason about. Anything larger is
# sliced and flagged so a runaway client can't bloat the prompt or storage.
_MAX_SELECTION_BARS = 500


class SelectionBar(BaseModel):
    """A single OHLCV candle inside a chart selection.

    ``extra="ignore"`` silently drops unknown keys; ``allow_inf_nan=False``
    rejects NaN/Inf so serialized metadata stays JSON-safe.
    """

    time: str = Field(..., max_length=40, description="ISO8601 bar timestamp")
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: Optional[float] = None
    volume: Optional[float] = None

    model_config = ConfigDict(allow_inf_nan=False, extra="ignore")


class ChartSelectionContext(AdditionalContextBase):
    """Context for a region or price level the user selected on the chart.

    Carries only the structured selection (bounds + OHLCV bars + optional note);
    there is no cropped screenshot — the exact bars are the agent's signal.
    """

    type: Literal["chart_selection"] = "chart_selection"
    symbol: str = Field(..., max_length=32, description="Ticker symbol of the chart (e.g. 'NVDA')")
    timeframe: Timeframe = Field(..., description="Chart interval; with symbol it is the chart id")
    selection_type: Literal["region", "price_level"] = Field(
        ..., description="'region' = time×price box, 'price_level' = a single price"
    )
    time_start: Optional[str] = Field(None, max_length=40, description="ISO8601 region start (region only)")
    time_end: Optional[str] = Field(None, max_length=40, description="ISO8601 region end (region only)")
    price_low: float = Field(..., description="Lower price bound (the level itself for price_level)")
    price_high: float = Field(..., description="Upper price bound")
    bars: list[SelectionBar] = Field(default_factory=list, description="OHLCV bars inside the selection")
    bars_truncated: bool = Field(False, description="True when bars were dropped to fit")
    label: Optional[str] = Field(
        None, max_length=500, description="Optional user-supplied note for this selection"
    )

    model_config = ConfigDict(allow_inf_nan=False)

    @model_validator(mode="after")
    def _validate_geometry(self) -> "ChartSelectionContext":
        """Require region bounds, normalize the price range, and cap bars.

        A price_level is a single price, so any stray high is collapsed onto
        price_low — the render and draw-back hint read only price_low, so the
        stored/replayed range must not disagree with it.
        """
        if self.selection_type == "region" and not (self.time_start and self.time_end):
            raise ValueError("region selection requires both time_start and time_end")
        if self.price_low > self.price_high:
            self.price_low, self.price_high = self.price_high, self.price_low
        if self.selection_type == "price_level":
            self.price_high = self.price_low
        if len(self.bars) > _MAX_SELECTION_BARS:
            self.bars = self.bars[:_MAX_SELECTION_BARS]
            self.bars_truncated = True
        return self


AdditionalContext = Annotated[
    Union[
        Annotated[SkillContext, Tag("skills")],
        Annotated[MultimodalContext, Tag("image")],
        Annotated[MultimodalContext, Tag("pdf")],
        Annotated[MultimodalContext, Tag("file")],
        Annotated[DirectiveContext, Tag("directive")],
        Annotated[WidgetContext, Tag("widget")],
        Annotated[ChartSelectionContext, Tag("chart_selection")],
    ],
    Discriminator(lambda v: v.get("type") if isinstance(v, dict) else getattr(v, "type", None)),
]


def sent_context(contexts: Optional[List[AdditionalContext]]) -> List[AdditionalContext]:
    """What the message itself carried, less the server's note for one try."""
    return [c for c in contexts or () if not getattr(c, "this_try", False)]


def format_additional_contexts(contexts: List[AdditionalContextBase]) -> str:
    """Join multiple context strings into a single markdown section with a separator."""
    if not contexts:
        return ""

    return "\n\n---\n\n" + "\n\n".join(contexts)
