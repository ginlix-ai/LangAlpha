import { api } from '@/api/client';

/** The pack's routes, `/api/v1/calls/*` (`src/packs/calls/routes.py`). */
const BASE = '/api/v1/calls';

export type Language = 'auto' | 'en' | 'zh' | 'zh-TW' | 'ja' | 'ko' | 'vi' | 'fr' | 'de' | 'es';
export type Platform = 'zoom' | 'google_meet' | 'teams' | 'webex';
export type MeetingStatus = 'scheduled' | 'joining' | 'recording' | 'processing' | 'done' | 'failed' | 'cancelled';

export interface Attendee {
  name: string;
  role: string | null;
}

export interface CallsStatus {
  earnings_source: boolean;
  bot_joins: boolean;
  model: boolean;
  languages: Record<Language, string>;
  unsupported_patterns: { code: string; why: string }[];
}

export interface MeetingDraft {
  title: string;
  meeting_url: string;
  platform: Platform;
  passcode: string | null;
  /** ISO 8601, or null when no time was found. */
  starts_at: string | null;
  timezone: string | null;
  attendees: Attendee[];
  warnings: string[];
  bot_joins: boolean;
}

export interface Meeting {
  meeting_id: string;
  title: string;
  meeting_url: string;
  platform: Platform;
  passcode: string | null;
  starts_at: string;
  attendees: Attendee[];
  language: Language;
  custom_guide: string | null;
  status: MeetingStatus;
  error: string | null;
  has_transcript: boolean;
  has_summary: boolean;
  created_at: string;
  transcript?: string | null;
  summary?: string | null;
}

export interface BookMeeting {
  title: string;
  meeting_url: string;
  passcode: string | null;
  starts_at: string;
  attendees: Attendee[];
  language: Language;
  custom_guide: string | null;
}

export interface EarningsEvent {
  symbol: string;
  /** `YYYY-MM-DD`. */
  date: string;
  eps_estimated: number | null;
  eps_actual: number | null;
  revenue_estimated: number | null;
  revenue_actual: number | null;
}

export interface CalendarData {
  meetings: Meeting[];
  earnings: EarningsEvent[];
  earnings_note: string | null;
}

export interface Preferences {
  tickers: string[];
  default_language: Language;
  custom_guide: string | null;
  show_earnings: boolean;
  show_meetings: boolean;
  week_starts_on: 0 | 1;
}

export interface Company {
  symbol: string;
  name: string;
  exchange: string | null;
}

export interface CallRef {
  symbol: string;
  year: number;
  quarter: number;
  date: string | null;
  label: string;
}

export interface Summary {
  summary_id: string;
  symbol: string;
  company: string | null;
  year: number;
  quarter: number;
  call_date: string | null;
  language: Language;
  created_at: string;
  summary?: string | null;
}

export interface SummarizeRequest {
  symbol: string;
  year: number;
  quarter: number;
  company: string | null;
  language: Language;
  custom_guide: string | null;
  refresh?: boolean;
}

/** A summary takes one model call over a whole transcript. */
const SUMMARY_TIMEOUT_MS = 180_000;

export const getStatus = async () => (await api.get<CallsStatus>(`${BASE}/status`)).data;

export const extractMeeting = async (details: string, timezone: string) =>
  (await api.post<MeetingDraft>(`${BASE}/meetings/extract`, { details, timezone }, { timeout: 60_000 })).data;

export const bookMeeting = async (body: BookMeeting) => (await api.post<Meeting>(`${BASE}/meetings`, body)).data;

export const listMeetings = async () => (await api.get<Meeting[]>(`${BASE}/meetings`)).data;

export const getMeeting = async (id: string) =>
  (await api.get<Meeting>(`${BASE}/meetings/${encodeURIComponent(id)}`)).data;

export const addTranscript = async (id: string, transcript: string) =>
  (
    await api.post<Meeting>(`${BASE}/meetings/${encodeURIComponent(id)}/transcript`, { transcript }, {
      timeout: SUMMARY_TIMEOUT_MS,
    })
  ).data;

export const cancelMeeting = async (id: string) =>
  (await api.post<Meeting>(`${BASE}/meetings/${encodeURIComponent(id)}/cancel`)).data;

export const deleteMeeting = async (id: string) => {
  await api.delete(`${BASE}/meetings/${encodeURIComponent(id)}`);
};

export const getCalendar = async (start: string, end: string) =>
  (await api.get<CalendarData>(`${BASE}/calendar`, { params: { start, end } })).data;

export const getPreferences = async () => (await api.get<Preferences>(`${BASE}/preferences`)).data;

export const putPreferences = async (prefs: Preferences) =>
  (await api.put<Preferences>(`${BASE}/preferences`, prefs)).data;

export const searchCompanies = async (q: string) =>
  (await api.get<Company[]>(`${BASE}/companies`, { params: { q } })).data;

export const listCalls = async (symbol: string) =>
  (await api.get<CallRef[]>(`${BASE}/earnings/${encodeURIComponent(symbol)}/calls`)).data;

export const summarizeCall = async (body: SummarizeRequest) =>
  (await api.post<Summary>(`${BASE}/summaries`, body, { timeout: SUMMARY_TIMEOUT_MS })).data;

export const listSummaries = async () => (await api.get<Summary[]>(`${BASE}/summaries`)).data;

export const getSummary = async (id: string) =>
  (await api.get<Summary>(`${BASE}/summaries/${encodeURIComponent(id)}`)).data;
