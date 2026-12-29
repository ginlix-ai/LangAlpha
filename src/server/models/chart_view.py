"""The charts a user is looking at as they send, a request's ``chart_views``.

The prompt names them in one line at most (``on_screen_reminder``); the turn's sandbox jobs read them as
chartkit's ``CHART_VIEWS_ENV`` (``src/server/utils/chart_view_context.py``), so a chart
snapshot the agent takes in that turn looks like what the user sees. They only
shape the turn's snapshots, so an invalid one is dropped rather than failing
the send.
"""

import logging
import re
from typing import Annotated, Any, Literal, Optional

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, ValidatorFunctionWrapHandler, field_validator, model_validator

from src.tools.chart_annotation.schemas import Timeframe

logger = logging.getLogger(__name__)

# Exchange-local wall clock, no zone: the chart's own time convention.
_VIEW_TIME = r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2})?)?$"
_LOCALE = re.compile(r"[a-z]{2,3}(-[A-Za-z0-9]{2,8})?")
_VIEW_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


ViewDate = Annotated[str, Field(pattern=_VIEW_TIME)]


class LayoutMatch(BaseModel):
    time: int = Field(ge=-62135596800, le=253402300799)
    length: Literal[10, 20, 40]


class LayoutSelection(BaseModel):
    panel: str = Field(min_length=1, max_length=40, pattern=r"^[a-z0-9-]+$")
    from_: int = Field(alias="from", ge=-62135596800, le=253402300799)
    to: int = Field(ge=-62135596800, le=253402300799)
    match: LayoutMatch | None = Field(default=None, exclude_if=lambda v: v is None)

    model_config = ConfigDict(serialize_by_alias=True)


class LayoutView(BaseModel):
    """The originating tab and pane windows for layout previews."""

    id: str = Field(pattern=f"^{_VIEW_ID.pattern}$")
    linked: bool
    selection: LayoutSelection | None = Field(default=None, exclude_if=lambda v: v is None)
    timeframes: list[Timeframe] = Field(default_factory=list, max_length=4, exclude_if=lambda v: not v)
    manual: list[bool] = Field(default_factory=list, max_length=4, exclude_if=lambda v: not v)
    windows: list[tuple[ViewDate, ViewDate] | None] = Field(min_length=1, max_length=4)
    right: list[Annotated[float, Field(ge=0, le=20_000)]] = Field(default_factory=list, max_length=4, exclude_if=lambda v: not v)


class ChartSettings(BaseModel):
    """What the reader has the single chart draw; no ``rsi`` is RSI off."""

    ma: list[Annotated[int, Field(ge=1, le=500)]] = Field(max_length=10)
    rsi: Annotated[int, Field(ge=2, le=200)] | None = None
    candle: Literal["standard", "hollow", "heikin-ashi", "ohlc", "volume-profile"]
    volume: list[Literal["session", "profile", "bubbles"]] = Field(max_length=3)
    scale: Literal["normal", "log", "percent"]


class ChartView(BaseModel):
    """One chart on screen: symbol, interval, theme, language, visible range and size."""

    # What the tab answers a live capture by; a layout's is ``layout.id``.
    id: str | None = Field(default=None, exclude_if=lambda v: v is None)
    symbol: str = Field(..., min_length=1, max_length=32)
    timeframe: Timeframe
    theme: Literal["dark", "light"]
    from_: ViewDate | None = Field(alias="from")
    to: ViewDate | None
    # Bounded so a crafted request cannot bloat every job's launch; chartkit
    # clamps to what it renders.
    width: int = Field(..., gt=0, le=20_000)
    height: int = Field(..., gt=0, le=20_000)
    # The reader's language, for a snapshot's labels and number formats. A
    # client that sends none, or one that is not a language tag, leaves it to
    # the snapshot's default rather than losing the view.
    locale: Optional[str] = None
    layout: LayoutView | None = Field(default=None, exclude_if=lambda v: v is None)
    settings: ChartSettings | None = Field(default=None, exclude_if=lambda v: v is None)

    @field_validator("id", mode="before")
    @classmethod
    def _readable_id(cls, v: Any) -> Optional[str]:
        return v if isinstance(v, str) and _VIEW_ID.fullmatch(v) else None

    @field_validator("settings", mode="wrap")
    @classmethod
    def _readable_settings(cls, v: Any, validate: ValidatorFunctionWrapHandler) -> Optional[ChartSettings]:
        # Like the locale: unreadable settings cost the snapshot those, not the view.
        try:
            return validate(v)
        except ValidationError:
            logger.warning("Dropped a chart view's settings")
            return None

    @model_validator(mode="after")
    def _primary_window(self):
        # A partial layout can still replay the other intervals.
        if self.from_ is None or self.to is None:
            if self.from_ != self.to or not self.layout or not any(self.layout.windows):
                raise ValueError("Missing chart window")
        return self

    @field_validator("locale", mode="before")
    @classmethod
    def _language_tag(cls, v: Any) -> Optional[str]:
        return v if isinstance(v, str) and _LOCALE.fullmatch(v) else None

    model_config = ConfigDict(
        extra="ignore",
        str_strip_whitespace=True,
        validate_by_alias=True,
        validate_by_name=True,
        serialize_by_alias=True,
    )


#: The most views a request is read for. A screen shows a few charts; the
#: rest of a longer list is dropped before any is validated or logged, so a
#: crafted one costs nothing.
MAX_CHART_VIEWS = 32


def _valid_views(items: Any) -> Any:
    """Keep the views that validate, logging the rest; anything but a list
    (or none) is no views."""
    if items is None:
        return None
    if not isinstance(items, list):
        logger.warning("Dropped chart views that were not a list: %s", type(items).__name__)
        return []
    if len(items) > MAX_CHART_VIEWS:
        logger.warning("Dropped %d chart views past the first %d", len(items) - MAX_CHART_VIEWS, MAX_CHART_VIEWS)
        items = items[:MAX_CHART_VIEWS]
    kept: list[ChartView] = []
    for item in items:
        try:
            kept.append(ChartView.model_validate(item))
        except ValidationError as e:
            logger.warning(
                "Dropped an invalid chart view: %s",
                "; ".join(
                    f"{'.'.join(map(str, err['loc'])) or 'item'}: {err['msg']}"
                    for err in e.errors(include_input=False)
                ),
            )
    return kept


#: A request's chart views; an invalid one is dropped, never a 422.
ChartViews = Optional[Annotated[list[ChartView], BeforeValidator(_valid_views)]]
