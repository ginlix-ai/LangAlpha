import { useEffect, useId, useRef, useState } from 'react';
import { useLocation } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Link as LinkIcon, MessageSquareText, Trash2, Video, X } from 'lucide-react';
import { formatApiErrorDetail } from '@/api/errors';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { SkeletonBar } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { mediumDate, clockTime, relativeTime } from '@/lib/format';
import Markdown from '@/pages/ChatAgent/components/Markdown';
import type { Attendee, Language, Meeting, MeetingDraft } from '../api';
import { useAskInChat } from '../components/askInChat';
import { ToolHeader } from '../components/chrome';
import { MONO, browserZone } from '../components/constants';
import { Empty, ErrorText, FieldLabel, GuideField, LanguageField, Notice, ToolCard, Working } from '../components/ui';
import {
  useAddTranscript,
  useBookMeeting,
  useCallsStatus,
  useCancelMeeting,
  useDeleteMeeting,
  useExtractMeeting,
  useMeeting,
  useMeetings,
  usePreferences,
} from '../hooks';

/** `YYYY-MM-DDTHH:mm` in the browser's zone, as a datetime-local input takes it. */
function toLocalInput(iso: string | null): string {
  if (!iso) return '';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '';
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

const attendeesText = (list: Attendee[]) => list.map((a) => (a.role ? `${a.name} (${a.role})` : a.name)).join('\n');

function parseAttendees(text: string): Attendee[] {
  return text
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => {
      const match = /^(.+?)\s*\((.+)\)$/.exec(line);
      return match ? { name: match[1].trim(), role: match[2].trim() } : { name: line, role: null };
    });
}

/** Step one: the pasted details and how the summary should read. */
function DetailsForm({
  onDraft,
  language,
  setLanguage,
  guide,
  setGuide,
}: {
  onDraft: (draft: MeetingDraft) => void;
  language: Language;
  setLanguage: (value: Language) => void;
  guide: string;
  setGuide: (value: string) => void;
}) {
  const { t } = useTranslation();
  const id = useId();
  const [details, setDetails] = useState('');
  const [showPatterns, setShowPatterns] = useState(false);
  const status = useCallsStatus();
  const extract = useExtractMeeting();
  const text = details.trim();

  const submit = () => {
    if (!text || extract.isPending) return;
    extract.mutate({ details: text, timezone: browserZone() }, { onSuccess: onDraft });
  };

  return (
    <ToolCard
      icon={Video}
      title={t('calls:tools.meetingAgent')}
      footer={
        <>
          <Button
            variant="ghost"
            onClick={() => {
              setDetails('');
              extract.reset();
            }}
            disabled={!details && !extract.error}
          >
            {t('calls:common.cancel')}
          </Button>
          <Button onClick={submit} disabled={!text || extract.isPending}>
            {t('calls:meeting.extract')}
          </Button>
        </>
      }
    >
      <LanguageField value={language} onChange={setLanguage} />
      <GuideField value={guide} onChange={setGuide} />
      <div>
        <FieldLabel htmlFor={id} required>
          {t('calls:meeting.paste')}
        </FieldLabel>
        <Textarea
          id={id}
          value={details}
          onChange={(event) => {
            setDetails(event.target.value);
            if (extract.isError) extract.reset();
          }}
          onKeyDown={(event) => {
            if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) submit();
          }}
          placeholder={t('calls:meeting.pastePlaceholder')}
          rows={7}
          maxLength={20000}
          spellCheck={false}
        />
      </div>
      <Notice>
        <ul className="list-disc space-y-1 pl-5">
          <li>{t('calls:meeting.noticeWindow')}</li>
          <li>{t('calls:meeting.noticeRegister')}</li>
        </ul>
        <button
          type="button"
          className="tap-target mt-1 pl-5 underline underline-offset-2"
          aria-expanded={showPatterns}
          onClick={() => setShowPatterns((v) => !v)}
        >
          {t('calls:meeting.unsupportedToggle')}
        </button>
        {showPatterns && status.data ? (
          <ul className="mt-2 list-disc space-y-0.5 pl-10 text-xs">
            {status.data.unsupported_patterns.map((pattern) => (
              <li key={pattern.code}>{t(`calls:meeting.unsupported.${pattern.code}`, { defaultValue: pattern.why })}</li>
            ))}
          </ul>
        ) : null}
      </Notice>
      {extract.isPending ? <Working label={t('calls:meeting.extracting')} /> : null}
      {extract.error ? <ErrorText>{formatApiErrorDetail(extract.error, t)}</ErrorText> : null}
    </ToolCard>
  );
}

/** Step two: what was read, for the user to correct before a bot is sent. */
function DraftReview({
  draft,
  language,
  guide,
  onBack,
  onBooked,
}: {
  draft: MeetingDraft;
  language: Language;
  guide: string;
  onBack: () => void;
  onBooked: (meeting: Meeting) => void;
}) {
  const { t } = useTranslation();
  const base = useId();
  const [title, setTitle] = useState(draft.title);
  const [startsAt, setStartsAt] = useState(toLocalInput(draft.starts_at));
  const [passcode, setPasscode] = useState(draft.passcode ?? '');
  const [attendees, setAttendees] = useState(attendeesText(draft.attendees));
  const book = useBookMeeting();
  const startDate = startsAt ? new Date(startsAt) : null;
  const valid = title.trim() !== '' && startDate !== null && !Number.isNaN(startDate.getTime());

  const submit = () => {
    if (!valid || !startDate || book.isPending) return;
    book.mutate(
      {
        title: title.trim(),
        meeting_url: draft.meeting_url,
        passcode: passcode.trim() || null,
        starts_at: startDate.toISOString(),
        attendees: parseAttendees(attendees),
        language,
        custom_guide: guide.trim() || null,
      },
      {
        onSuccess: (meeting) => {
          toast({ title: t('calls:meeting.booked'), description: meeting.title });
          onBooked(meeting);
        },
      },
    );
  };

  return (
    <ToolCard
      icon={Video}
      title={t('calls:meeting.reviewTitle')}
      footer={
        <>
          <Button variant="ghost" onClick={onBack}>
            {t('calls:common.back')}
          </Button>
          <Button onClick={submit} disabled={!valid || book.isPending}>
            {book.isPending ? t('calls:meeting.booking') : t('calls:meeting.book')}
          </Button>
        </>
      }
    >
      <div
        className="flex items-center gap-2 rounded-lg border px-3 py-2.5 text-sm"
        style={{ borderColor: 'var(--color-border-muted)' }}
      >
        <LinkIcon aria-hidden="true" className="h-4 w-4 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
        <Badge variant="muted">{t(`calls:platforms.${draft.platform}`)}</Badge>
        <span className="truncate" style={{ ...MONO, color: 'var(--color-text-secondary)' }} title={draft.meeting_url}>
          {draft.meeting_url}
        </span>
      </div>
      <div>
        <FieldLabel htmlFor={`${base}-title`} required>
          {t('calls:meeting.title')}
        </FieldLabel>
        <Input id={`${base}-title`} value={title} onChange={(e) => setTitle(e.target.value)} maxLength={200} />
      </div>
      <div className="grid gap-5 sm:grid-cols-2">
        <div>
          <FieldLabel htmlFor={`${base}-when`} required>
            {t('calls:meeting.startsAt')}
          </FieldLabel>
          <Input id={`${base}-when`} type="datetime-local" value={startsAt} onChange={(e) => setStartsAt(e.target.value)} />
          <p className="mt-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('calls:meeting.inZone', { zone: browserZone() })}
          </p>
        </div>
        <div>
          <FieldLabel htmlFor={`${base}-code`} optional>
            {t('calls:meeting.passcode')}
          </FieldLabel>
          <Input id={`${base}-code`} value={passcode} onChange={(e) => setPasscode(e.target.value)} maxLength={128} style={MONO} />
        </div>
      </div>
      <div>
        <FieldLabel htmlFor={`${base}-who`} optional>
          {t('calls:meeting.attendees')}
        </FieldLabel>
        <Textarea
          id={`${base}-who`}
          value={attendees}
          onChange={(e) => setAttendees(e.target.value)}
          placeholder={t('calls:meeting.attendeesPlaceholder')}
          rows={3}
        />
      </div>
      {draft.warnings.length > 0 ? (
        <Notice>
          <ul className="list-disc space-y-1 pl-5">
            {draft.warnings.map((warning) => (
              <li key={warning}>{warning}</li>
            ))}
          </ul>
        </Notice>
      ) : null}
      {!draft.bot_joins ? <Notice tone="neutral">{t('calls:meeting.noBot')}</Notice> : null}
      {book.error ? <ErrorText>{formatApiErrorDetail(book.error, t)}</ErrorText> : null}
    </ToolCard>
  );
}

const STATUS_TONE: Record<Meeting['status'], string> = {
  scheduled: 'var(--color-text-secondary)',
  joining: 'var(--color-accent-primary)',
  recording: 'var(--color-accent-primary)',
  processing: 'var(--color-accent-primary)',
  done: 'var(--color-profit)',
  failed: 'var(--color-loss)',
  cancelled: 'var(--color-text-tertiary)',
};

function MeetingRow({ meeting, selected, onSelect }: { meeting: Meeting; selected: boolean; onSelect: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const when = new Date(meeting.starts_at);
  return (
    <li>
      <button
        type="button"
        onClick={onSelect}
        aria-expanded={selected}
        className="flex w-full items-center gap-4 rounded-lg px-3 py-2.5 text-left transition-colors hover:bg-(--color-bg-hover)"
        style={selected ? { background: 'var(--color-bg-hover)' } : undefined}
      >
        <div className="w-24 shrink-0 text-xs" style={{ ...MONO, color: 'var(--color-text-secondary)' }}>
          <div>{mediumDate(when, locale)}</div>
          <div style={{ color: 'var(--color-text-tertiary)' }}>{clockTime(when, locale)}</div>
        </div>
        <div className="min-w-0 flex-1">
          <div className="truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
            {meeting.title}
          </div>
          <div className="truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t(`calls:platforms.${meeting.platform}`)}
            {meeting.attendees.length > 0 ? ` · ${meeting.attendees.map((a) => a.name).join(', ')}` : ''}
          </div>
        </div>
        <span className="shrink-0 text-xs" style={{ color: STATUS_TONE[meeting.status] }}>
          {t(`calls:status.${meeting.status}`)}
        </span>
      </button>
    </li>
  );
}

/** A booked call opened: its notes, its transcript, and what can be done with it. */
function MeetingDetail({ id, onClose }: { id: string; onClose: () => void }) {
  const { t } = useTranslation();
  const base = useId();
  const { data: meeting, isLoading } = useMeeting(id);
  const [transcript, setTranscript] = useState('');
  const [showTranscript, setShowTranscript] = useState(false);
  const add = useAddTranscript();
  const cancel = useCancelMeeting();
  const remove = useDeleteMeeting();
  const ask = useAskInChat();

  if (isLoading || !meeting) {
    return <SkeletonBar className="block h-40 w-full rounded-xl" />;
  }
  const canCancel = meeting.status === 'scheduled' || meeting.status === 'failed';
  const onError = (error: unknown) => toast({ variant: 'destructive', title: formatApiErrorDetail(error, t) });

  return (
    <section
      aria-label={meeting.title}
      className="rounded-xl border p-5"
      style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
    >
      <div className="mb-4 flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          <h3 className="title-font truncate text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {meeting.title}
          </h3>
          <a
            href={meeting.meeting_url}
            target="_blank"
            rel="noopener noreferrer"
            className="block truncate text-xs underline-offset-2 hover:underline"
            style={{ ...MONO, color: 'var(--color-text-tertiary)' }}
          >
            {meeting.meeting_url}
          </a>
        </div>
        <div className="flex flex-wrap gap-2">
          {meeting.summary ? (
            <Button
              variant="outline"
              size="sm"
              className="gap-1.5"
              onClick={() =>
                void ask(
                  t('calls:meeting.askPrompt', { title: meeting.title, id: meeting.meeting_id }),
                )
              }
            >
              <MessageSquareText aria-hidden="true" className="h-3.5 w-3.5" />
              {t('calls:common.askInChat')}
            </Button>
          ) : null}
          {canCancel ? (
            <Button variant="outline" size="sm" disabled={cancel.isPending} onClick={() => cancel.mutate(meeting.meeting_id, { onError })}>
              {t('calls:meeting.cancelCall')}
            </Button>
          ) : null}
          <Button
            variant="ghost"
            size="sm"
            aria-label={t('calls:meeting.delete')}
            disabled={remove.isPending}
            onClick={() => remove.mutate(meeting.meeting_id, { onSuccess: onClose, onError })}
          >
            <Trash2 aria-hidden="true" className="h-4 w-4" />
          </Button>
          <Button variant="ghost" size="sm" aria-label={t('calls:common.close')} onClick={onClose}>
            <X aria-hidden="true" className="h-4 w-4" />
          </Button>
        </div>
      </div>

      {meeting.error ? <ErrorText>{meeting.error}</ErrorText> : null}

      {meeting.summary ? (
        <Markdown content={meeting.summary} variant="compact" />
      ) : add.isPending || meeting.status === 'processing' ? (
        <Working label={t('calls:meeting.summarizing')} />
      ) : (
        <form
          className="flex flex-col gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            if (transcript.trim().length < 50) return;
            add.mutate({ id: meeting.meeting_id, transcript: transcript.trim() }, { onError });
          }}
        >
          <FieldLabel htmlFor={`${base}-transcript`}>{t('calls:meeting.addTranscript')}</FieldLabel>
          <Textarea
            id={`${base}-transcript`}
            value={transcript}
            onChange={(e) => setTranscript(e.target.value)}
            placeholder={t('calls:meeting.transcriptPlaceholder')}
            rows={6}
          />
          <div className="flex justify-end">
            <Button type="submit" size="sm" disabled={transcript.trim().length < 50}>
              {t('calls:meeting.summarize')}
            </Button>
          </div>
        </form>
      )}

      {meeting.transcript ? (
        <div className="mt-4">
          <button
            type="button"
            className="tap-target text-sm underline-offset-2 hover:underline"
            style={{ color: 'var(--color-text-secondary)' }}
            aria-expanded={showTranscript}
            onClick={() => setShowTranscript((v) => !v)}
          >
            {showTranscript ? t('calls:meeting.hideTranscript') : t('calls:meeting.showTranscript')}
          </button>
          {showTranscript ? (
            <pre
              className="mt-2 max-h-96 overflow-auto whitespace-pre-wrap rounded-lg p-3 text-xs"
              style={{ ...MONO, background: 'var(--color-bg-page)', color: 'var(--color-text-secondary)' }}
            >
              {meeting.transcript}
            </pre>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}

function MeetingList({ selected, onSelect }: { selected: string | null; onSelect: (id: string | null) => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { data, isLoading, error } = useMeetings();
  if (error) return <ErrorText>{t('calls:meeting.loadFailed')}</ErrorText>;
  if (isLoading || !data) {
    return (
      <div className="flex flex-col gap-2">
        {[0, 1, 2].map((row) => (
          <SkeletonBar key={row} className="block h-12 w-full rounded-lg" />
        ))}
      </div>
    );
  }
  if (data.length === 0) return <Empty>{t('calls:meeting.empty')}</Empty>;
  const upcoming = data.filter((m) => new Date(m.starts_at).getTime() >= now - 2 * 3600_000);
  const past = data.filter((m) => new Date(m.starts_at).getTime() < now - 2 * 3600_000).reverse();
  const group = (label: string, list: Meeting[]) =>
    list.length > 0 ? (
      <div>
        <h3 className="mb-1 px-3 text-xs font-medium uppercase tracking-wide" style={{ color: 'var(--color-text-tertiary)' }}>
          {label}
        </h3>
        <ul className="flex flex-col">
          {list.map((m) => (
            <MeetingRow
              key={m.meeting_id}
              meeting={m}
              selected={selected === m.meeting_id}
              onSelect={() => onSelect(selected === m.meeting_id ? null : m.meeting_id)}
            />
          ))}
        </ul>
      </div>
    ) : null;
  const next = upcoming[0];
  return (
    <div className="flex flex-col gap-4">
      {next ? (
        <p className="px-3 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('calls:meeting.nextCall', { when: relativeTime(next.starts_at, locale, now) })}
        </p>
      ) : null}
      {group(t('calls:meeting.upcoming'), upcoming)}
      {group(t('calls:meeting.past'), past)}
    </div>
  );
}

/** Meeting Agent: paste an invite, check what was read, book a bot to take the notes. */
function MeetingAgent() {
  const { t } = useTranslation();
  const prefs = usePreferences();
  const [language, setLanguage] = useState<Language>('auto');
  const [guide, setGuide] = useState('');
  const [draft, setDraft] = useState<MeetingDraft | null>(null);
  // A call opened from the calendar arrives selected.
  const location = useLocation();
  const arriving = (location.state as { meetingId?: string } | null)?.meetingId ?? null;
  const [selected, setSelected] = useState<string | null>(arriving);

  // The forms open with the calendar's saved defaults, once: a later refetch
  // must not overwrite what the user has typed since.
  const loaded = prefs.data;
  const seeded = useRef(false);
  useEffect(() => {
    if (!loaded || seeded.current) return;
    seeded.current = true;
    setLanguage(loaded.default_language);
    setGuide(loaded.custom_guide ?? '');
  }, [loaded]);

  return (
    <>
      <ToolHeader title={t('calls:tools.meetingAgent')} />
      <div className="min-h-0 flex-1 overflow-y-auto px-[clamp(16px,3vw,32px)] pb-12 pt-8">
        <div className="mx-auto flex max-w-[760px] flex-col gap-8">
          {draft ? (
            <DraftReview
              draft={draft}
              language={language}
              guide={guide}
              onBack={() => setDraft(null)}
              onBooked={(meeting) => {
                setDraft(null);
                setSelected(meeting.meeting_id);
              }}
            />
          ) : (
            <DetailsForm onDraft={setDraft} language={language} setLanguage={setLanguage} guide={guide} setGuide={setGuide} />
          )}
          <section aria-labelledby="calls-booked" className="flex flex-col gap-3">
            <h2 id="calls-booked" className="title-font text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
              {t('calls:meeting.yourCalls')}
            </h2>
            {selected ? <MeetingDetail id={selected} onClose={() => setSelected(null)} /> : null}
            <MeetingList selected={selected} onSelect={setSelected} />
          </section>
        </div>
      </div>
    </>
  );
}

export default MeetingAgent;
