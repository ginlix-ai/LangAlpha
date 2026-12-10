"""The calls pages' routes: the meeting agent, the calendar, the summarizer
and the calendar's preferences."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field, field_validator

from src.packs.calls import bots, earnings, meeting_details, store, summarizer
from src.server.pack_api.feed import publish_pack_event
from src.server.pack_api.http import CurrentUserId, pack_refusal
from src.server.pack_api.runtime import llm_service

PACK = "calls"
#: The event the user's open tabs get when a booked call changes.
MEETINGS_CHANGED = "meetings_changed"

router = APIRouter(prefix="/api/v1/calls", tags=["Calls"])

Language = Literal["auto", "en", "zh", "zh-TW", "ja", "ko", "vi", "fr", "de", "es"]


# --------------------------------------------------------------------------- models


class AttendeeModel(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    role: str | None = Field(None, max_length=200)


class StatusResponse(BaseModel):
    earnings_source: bool
    bot_joins: bool
    model: bool
    languages: dict[str, str]
    unsupported_patterns: list[dict[str, str]]


class ExtractRequest(BaseModel):
    details: str = Field(..., min_length=1, max_length=20_000)
    timezone: str | None = Field(None, max_length=64)


class DraftResponse(BaseModel):
    title: str
    meeting_url: str
    platform: str
    passcode: str | None
    starts_at: datetime | None
    timezone: str | None
    attendees: list[AttendeeModel]
    warnings: list[str]
    bot_joins: bool


class BookRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    meeting_url: str = Field(..., min_length=8, max_length=2000)
    passcode: str | None = Field(None, max_length=128)
    starts_at: datetime
    attendees: list[AttendeeModel] = Field(default_factory=list, max_length=50)
    language: Language = "auto"
    custom_guide: str | None = Field(None, max_length=4000)

    @field_validator("starts_at")
    @classmethod
    def _aware(cls, v: datetime) -> datetime:
        return meeting_details.as_utc(v)


class MeetingResponse(BaseModel):
    meeting_id: str
    title: str
    meeting_url: str
    platform: str
    passcode: str | None
    starts_at: datetime
    attendees: list[AttendeeModel]
    language: str
    custom_guide: str | None
    status: str
    error: str | None
    has_transcript: bool
    has_summary: bool
    created_at: datetime
    transcript: str | None = None
    summary: str | None = None


class TranscriptRequest(BaseModel):
    transcript: str = Field(..., min_length=50, max_length=1_000_000)


class EarningsEventModel(BaseModel):
    symbol: str
    date: str
    eps_estimated: float | None = None
    eps_actual: float | None = None
    revenue_estimated: float | None = None
    revenue_actual: float | None = None


class CalendarResponse(BaseModel):
    meetings: list[MeetingResponse]
    earnings: list[EarningsEventModel]
    #: Why earnings are missing, when they are: no source, or it failed.
    earnings_note: str | None = None


class PreferencesModel(BaseModel):
    tickers: list[str] = Field(default_factory=list, max_length=100)
    default_language: Language = "auto"
    custom_guide: str | None = Field(None, max_length=4000)
    show_earnings: bool = True
    show_meetings: bool = True
    week_starts_on: Literal[0, 1] = 0

    @field_validator("tickers")
    @classmethod
    def _tickers(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        for raw in v:
            symbol = earnings.normalize_symbol(raw)
            if symbol not in out:
                out.append(symbol)
        return out


class CompanyModel(BaseModel):
    symbol: str
    name: str
    exchange: str | None = None


class CallRefModel(BaseModel):
    symbol: str
    year: int
    quarter: int
    date: str | None
    label: str


class SummarizeRequest(BaseModel):
    symbol: str
    year: int = Field(..., ge=1990, le=2100)
    quarter: int = Field(..., ge=1, le=4)
    company: str | None = Field(None, max_length=200)
    language: Language = "auto"
    custom_guide: str | None = Field(None, max_length=4000)
    refresh: bool = False


class SummaryResponse(BaseModel):
    summary_id: str
    symbol: str
    company: str | None
    year: int
    quarter: int
    call_date: date | None
    language: str
    created_at: datetime
    summary: str | None = None


# --------------------------------------------------------------------------- helpers


def _meeting(row: dict[str, Any]) -> MeetingResponse:
    return MeetingResponse(**{**row, "meeting_id": str(row["meeting_id"])})


def _summary(row: dict[str, Any]) -> SummaryResponse:
    return SummaryResponse(**{**row, "summary_id": str(row["summary_id"])})


def _source() -> earnings.EarningsSource:
    try:
        return earnings.source()
    except earnings.SourceMissing as e:
        raise pack_refusal(PACK, "no_earnings_source", f"Earnings calls are unavailable: {e}.", status_code=503) from e


def _source_failed(e: earnings.SourceFailed) -> HTTPException:
    return HTTPException(status_code=502, detail=f"Earnings data is unavailable right now: {e}.")


def _no_model(e: Exception) -> HTTPException:
    return pack_refusal(PACK, "no_model", f"Summaries are unavailable: {e}.", status_code=503)


async def _changed(user_id: str, meeting_id: str, change: str) -> None:
    await publish_pack_event(user_id, PACK, MEETINGS_CHANGED, change=change, meeting_id=meeting_id)


# --------------------------------------------------------------------------- status


@router.get("/status", response_model=StatusResponse)
async def get_status(user_id: CurrentUserId) -> StatusResponse:
    try:
        earnings.source()
        has_source = True
    except earnings.SourceMissing:
        has_source = False
    return StatusResponse(
        earnings_source=has_source,
        bot_joins=bots.bot().joins,
        model=llm_service() is not None,
        languages=summarizer.LANGUAGES,
        unsupported_patterns=[{"code": code, "why": why} for code, _, why in meeting_details.UNSUPPORTED_PATTERNS],
    )


# --------------------------------------------------------------------------- meeting agent


@router.post("/meetings/extract", response_model=DraftResponse)
async def extract_meeting(request: ExtractRequest, user_id: CurrentUserId) -> DraftResponse:
    try:
        draft = await meeting_details.extract(request.details, user_id=user_id, user_zone=request.timezone)
    except meeting_details.DetailsRefused as e:
        raise pack_refusal(PACK, "unsupported_link", str(e), status_code=422, reason=e.code) from e
    return DraftResponse(
        title=draft.title,
        meeting_url=draft.meeting_url,
        platform=draft.platform,
        passcode=draft.passcode,
        starts_at=draft.starts_at,
        timezone=draft.timezone,
        attendees=[AttendeeModel(name=a.name, role=a.role) for a in draft.attendees],
        warnings=draft.warnings,
        bot_joins=bots.bot().joins,
    )


@router.post("/meetings", response_model=MeetingResponse, status_code=201)
async def book_meeting(request: BookRequest, user_id: CurrentUserId) -> MeetingResponse:
    try:
        url, platform = meeting_details.classify_link(request.meeting_url)
    except meeting_details.DetailsRefused as e:
        raise pack_refusal(PACK, "unsupported_link", str(e), status_code=422, reason=e.code) from e
    if request.starts_at < datetime.now(UTC) - timedelta(minutes=5):
        raise pack_refusal(PACK, "in_the_past", "This call's start time has passed.", status_code=422)
    try:
        bot_id = await bots.bot().schedule(meeting_url=url, starts_at=request.starts_at, passcode=request.passcode)
    except bots.BotRefused as e:
        raise pack_refusal(PACK, "bot_refused", f"The call was not booked: {e}.", status_code=502) from e
    row = await store.create_meeting(
        user_id,
        {
            "title": request.title.strip(),
            "meeting_url": url,
            "platform": platform,
            "passcode": request.passcode,
            "starts_at": request.starts_at,
            "attendees": [a.model_dump() for a in request.attendees],
            "language": request.language,
            "custom_guide": request.custom_guide,
            "bot_id": bot_id,
        },
    )
    await _changed(user_id, str(row["meeting_id"]), "booked")
    return _meeting(row)


@router.get("/meetings", response_model=list[MeetingResponse])
async def list_meetings(
    user_id: CurrentUserId,
    start: datetime | None = None,
    end: datetime | None = None,
    include_cancelled: bool = False,
) -> list[MeetingResponse]:
    rows = await store.list_meetings(user_id, start, end, include_cancelled=include_cancelled)
    return [_meeting(r) for r in rows]


@router.get("/meetings/{meeting_id}", response_model=MeetingResponse)
async def get_meeting(meeting_id: str, user_id: CurrentUserId) -> MeetingResponse:
    row = await _own_meeting(user_id, meeting_id, with_text=True)
    return _meeting(row)


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


async def _own_meeting(user_id: str, meeting_id: str, *, with_text: bool = False) -> dict[str, Any]:
    row = await store.get_meeting(user_id, meeting_id, with_text=with_text) if _is_uuid(meeting_id) else None
    if row is None:
        raise HTTPException(status_code=404, detail="No such call")
    return row


@router.post("/meetings/{meeting_id}/transcript", response_model=MeetingResponse)
async def add_transcript(meeting_id: str, request: TranscriptRequest, user_id: CurrentUserId) -> MeetingResponse:
    """Keeps a call's transcript and summarizes it, in one step."""
    row = await _own_meeting(user_id, meeting_id)
    await store.update_meeting(user_id, meeting_id, transcript=request.transcript, status="processing", error=None)
    await _changed(user_id, meeting_id, "processing")
    try:
        summary = await summarizer.summarize(
            user_id=user_id, transcript=request.transcript, kind="meeting", title=row["title"],
            language=row["language"], guide=row["custom_guide"],
        )
    except summarizer.SummaryUnavailable as e:
        await store.update_meeting(user_id, meeting_id, status="failed", error=str(e))
        await _changed(user_id, meeting_id, "failed")
        raise _no_model(e) from e
    except Exception as e:
        await store.update_meeting(user_id, meeting_id, status="failed", error="The summary could not be written.")
        await _changed(user_id, meeting_id, "failed")
        raise HTTPException(status_code=502, detail="The summary could not be written. Try again.") from e
    await store.update_meeting(user_id, meeting_id, summary=summary, status="done")
    await _changed(user_id, meeting_id, "done")
    return _meeting(await _own_meeting(user_id, meeting_id, with_text=True))


@router.post("/meetings/{meeting_id}/cancel", response_model=MeetingResponse)
async def cancel_meeting(meeting_id: str, user_id: CurrentUserId) -> MeetingResponse:
    row = await _own_meeting(user_id, meeting_id)
    if row["status"] not in ("scheduled", "failed"):
        raise pack_refusal(PACK, "not_cancellable", "Only a call that has not started can be cancelled.")
    if row.get("bot_id"):
        await bots.bot().cancel(row["bot_id"])
    updated = await store.update_meeting(user_id, meeting_id, status="cancelled")
    await _changed(user_id, meeting_id, "cancelled")
    return _meeting(updated or row)


@router.delete("/meetings/{meeting_id}", status_code=204)
async def delete_meeting(meeting_id: str, user_id: CurrentUserId) -> Response:
    row = await _own_meeting(user_id, meeting_id)
    if row.get("bot_id") and row["status"] == "scheduled":
        await bots.bot().cancel(row["bot_id"])
    await store.delete_meeting(user_id, meeting_id)
    await _changed(user_id, meeting_id, "deleted")
    return Response(status_code=204)


# --------------------------------------------------------------------------- calendar


@router.get("/calendar", response_model=CalendarResponse)
async def get_calendar(
    user_id: CurrentUserId,
    start: date = Query(...),
    end: date = Query(...),
) -> CalendarResponse:
    """Booked calls and the tracked tickers' earnings dates in [start, end]."""
    if end < start or (end - start).days > 62:
        raise HTTPException(status_code=400, detail="A calendar range is at most 62 days, end on or after start.")
    prefs = await store.get_preferences(user_id)
    meetings: list[MeetingResponse] = []
    if prefs["show_meetings"]:
        rows = await store.list_meetings(
            user_id,
            datetime.combine(start, datetime.min.time(), UTC) - timedelta(days=1),
            datetime.combine(end, datetime.min.time(), UTC) + timedelta(days=2),
        )
        meetings = [_meeting(r) for r in rows]
    events: list[EarningsEventModel] = []
    note = None
    if prefs["show_earnings"] and prefs["tickers"]:
        try:
            found = await earnings.upcoming(list(prefs["tickers"]), start, end)
            events = [EarningsEventModel(**vars(e)) for e in found]
        except earnings.SourceMissing as e:
            note = str(e)
    return CalendarResponse(meetings=meetings, earnings=events, earnings_note=note)


@router.get("/preferences", response_model=PreferencesModel)
async def get_preferences(user_id: CurrentUserId) -> PreferencesModel:
    return PreferencesModel(**await store.get_preferences(user_id))


@router.put("/preferences", response_model=PreferencesModel)
async def put_preferences(request: PreferencesModel, user_id: CurrentUserId) -> PreferencesModel:
    saved = await store.put_preferences(user_id, request.model_dump())
    await publish_pack_event(user_id, PACK, "preferences_changed")
    return PreferencesModel(**saved)


# --------------------------------------------------------------------------- summarizer


@router.get("/companies", response_model=list[CompanyModel])
async def search_companies(user_id: CurrentUserId, q: str = Query(..., min_length=1, max_length=40)) -> list[CompanyModel]:
    try:
        found = await _source().search(q)
    except earnings.SourceFailed as e:
        raise _source_failed(e) from e
    return [CompanyModel(**vars(c)) for c in found]


@router.get("/earnings/{symbol}/calls", response_model=list[CallRefModel])
async def list_calls(symbol: str, user_id: CurrentUserId) -> list[CallRefModel]:
    try:
        symbol = earnings.normalize_symbol(symbol)
        refs = await _source().calls(symbol)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except earnings.SourceFailed as e:
        raise _source_failed(e) from e
    return [CallRefModel(symbol=r.symbol, year=r.year, quarter=r.quarter, date=r.date, label=r.label) for r in refs]


@router.post("/summaries", response_model=SummaryResponse)
async def summarize_call(request: SummarizeRequest, user_id: CurrentUserId) -> SummaryResponse:
    try:
        symbol = earnings.normalize_symbol(request.symbol)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    digest = summarizer.guide_digest(request.custom_guide)
    if not request.refresh:
        hit = await store.cached_summary(user_id, symbol, request.year, request.quarter, request.language, digest)
        if hit:
            return _summary(hit)
    source = _source()
    try:
        transcript = await source.transcript(symbol, request.year, request.quarter)
        refs = await source.calls(symbol)
    except earnings.SourceFailed as e:
        raise _source_failed(e) from e
    if not transcript:
        raise pack_refusal(
            PACK, "no_transcript", f"No transcript is available for {symbol} Q{request.quarter} {request.year}.",
            status_code=404,
        )
    call_date = next((r.date for r in refs if r.year == request.year and r.quarter == request.quarter), None)
    title = f"{request.company or symbol} ({symbol}) Q{request.quarter} {request.year} earnings call"
    try:
        text = await summarizer.summarize(
            user_id=user_id, transcript=transcript, kind="earnings", title=title,
            language=request.language, guide=request.custom_guide,
        )
    except summarizer.SummaryUnavailable as e:
        raise _no_model(e) from e
    row = await store.save_summary(
        user_id, symbol=symbol, company=request.company, year=request.year, quarter=request.quarter,
        call_date=call_date, language=request.language, guide_digest=digest, summary=text,
    )
    return _summary(row)


@router.get("/summaries", response_model=list[SummaryResponse])
async def list_summaries(user_id: CurrentUserId) -> list[SummaryResponse]:
    return [_summary(r) for r in await store.recent_summaries(user_id)]


@router.get("/summaries/{summary_id}", response_model=SummaryResponse)
async def get_summary(summary_id: str, user_id: CurrentUserId) -> SummaryResponse:
    row = await store.get_summary(user_id, summary_id) if _is_uuid(summary_id) else None
    if row is None:
        raise HTTPException(status_code=404, detail="No such summary")
    return _summary(row)
