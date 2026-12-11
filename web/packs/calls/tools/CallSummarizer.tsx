import { useEffect, useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Copy, FileText, MessageSquareText, RefreshCw } from 'lucide-react';
import { formatApiErrorDetail } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { Select } from '@/components/ui/select';
import { SkeletonBar } from '@/components/ui/skeleton';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { formatCalendarDay, relativeTime } from '@/lib/format';
import Markdown from '@/pages/ChatAgent/components/Markdown';
import type { CallRef, Company, Language, Summary } from '../api';
import { useAskInChat } from '../components/askInChat';
import { ToolHeader } from '../components/chrome';
import { TickerPicker } from '../components/TickerPicker';
import { MONO } from '../components/constants';
import { Empty, ErrorText, FieldLabel, GuideField, LanguageField, Notice, ToolCard, Working } from '../components/ui';
import { useCallRefs, useCallsStatus, usePreferences, useSummaries, useSummarize, useSummary } from '../hooks';

const callKey = (c: Pick<CallRef, 'year' | 'quarter'>) => `${c.year}-Q${c.quarter}`;

function SummaryView({ summary, onRegenerate, regenerating }: { summary: Summary; onRegenerate?: () => void; regenerating?: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const ask = useAskInChat();
  const name = summary.company ? `${summary.company} (${summary.symbol})` : summary.symbol;
  const label = `Q${summary.quarter} ${summary.year}`;
  return (
    <article
      className="rounded-xl border p-6 sm:p-8"
      style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-card)' }}
    >
      <header className="mb-5 flex flex-wrap items-start justify-between gap-3">
        <div>
          <h2 className="title-font text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {name}
          </h2>
          <p className="text-sm" style={{ ...MONO, color: 'var(--color-text-tertiary)' }}>
            {t('calls:summarizer.callOf', { label })}
            {summary.call_date ? ` · ${formatCalendarDay(summary.call_date, locale)}` : ''}
          </p>
        </div>
        <div className="flex flex-wrap gap-2">
          <Button
            variant="outline"
            size="sm"
            className="gap-1.5"
            onClick={() =>
              void ask(t('calls:summarizer.askPrompt', { name, label, summary: summary.summary ?? '' }))
            }
          >
            <MessageSquareText aria-hidden="true" className="h-3.5 w-3.5" />
            {t('calls:common.askInChat')}
          </Button>
          <Button
            variant="ghost"
            size="sm"
            aria-label={t('calls:common.copy')}
            onClick={() => {
              void navigator.clipboard?.writeText(summary.summary ?? '').then(
                () => toast({ title: t('calls:common.copied') }),
                () => toast({ variant: 'destructive', title: t('calls:common.copyFailed') }),
              );
            }}
          >
            <Copy aria-hidden="true" className="h-4 w-4" />
          </Button>
          {onRegenerate ? (
            <Button variant="ghost" size="sm" aria-label={t('calls:summarizer.regenerate')} disabled={regenerating} onClick={onRegenerate}>
              <RefreshCw aria-hidden="true" className="h-4 w-4" />
            </Button>
          ) : null}
        </div>
      </header>
      {regenerating ? <Working label={t('calls:summarizer.working', { label })} /> : <Markdown content={summary.summary ?? ''} variant="compact" />}
    </article>
  );
}

function RecentSummaries({ onOpen }: { onOpen: (id: string) => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { data, isLoading } = useSummaries();
  if (isLoading) return <SkeletonBar className="block h-24 w-full rounded-xl" />;
  if (!data || data.length === 0) return <Empty>{t('calls:summarizer.emptyRecent')}</Empty>;
  return (
    <ul className="flex flex-col">
      {data.map((s) => (
        <li key={s.summary_id}>
          <button
            type="button"
            onClick={() => onOpen(s.summary_id)}
            className="flex w-full items-center gap-4 rounded-lg px-3 py-2.5 text-left transition-colors hover:bg-(--color-bg-hover)"
          >
            <span className="w-16 shrink-0 text-sm font-medium" style={{ ...MONO, color: 'var(--color-text-primary)' }}>
              {s.symbol}
            </span>
            <span className="min-w-0 flex-1 truncate text-sm" style={{ color: 'var(--color-text-secondary)' }}>
              {s.company ?? s.symbol}
            </span>
            <span className="shrink-0 text-xs" style={{ ...MONO, color: 'var(--color-text-tertiary)' }}>
              Q{s.quarter} {s.year}
            </span>
            <span className="hidden w-28 shrink-0 text-right text-xs sm:block" style={{ color: 'var(--color-text-tertiary)' }}>
              {relativeTime(s.created_at, locale, now)}
            </span>
          </button>
        </li>
      ))}
    </ul>
  );
}

/** Call Summarizer: pick a ticker and one of its earnings calls, get the summary. */
function CallSummarizer() {
  const { t } = useTranslation();
  const locale = useLocale();
  const base = useId();
  const status = useCallsStatus();
  const prefs = usePreferences();
  const [company, setCompany] = useState<Company | null>(null);
  const [call, setCall] = useState('');
  const [language, setLanguage] = useState<Language>('auto');
  const [guide, setGuide] = useState('');
  const [openId, setOpenId] = useState<string | null>(null);
  const refs = useCallRefs(company?.symbol ?? null);
  const summarize = useSummarize();
  const opened = useSummary(openId);

  const loaded = prefs.data;
  const seeded = useRef(false);
  useEffect(() => {
    if (!loaded || seeded.current) return;
    seeded.current = true;
    setLanguage(loaded.default_language);
    setGuide(loaded.custom_guide ?? '');
  }, [loaded]);

  const calls = refs.data ?? [];
  // The newest call until the user picks another of this ticker's.
  const chosen = calls.find((c) => callKey(c) === call) ?? calls[0] ?? null;
  const run = (refresh = false) => {
    if (!company || !chosen) return;
    setOpenId(null);
    summarize.mutate({
      symbol: company.symbol,
      company: company.name,
      year: chosen.year,
      quarter: chosen.quarter,
      language,
      custom_guide: guide.trim() || null,
      refresh,
    });
  };
  const shown: Summary | undefined = openId ? opened.data : summarize.data;
  const noSource = status.data && !status.data.earnings_source;

  return (
    <>
      <ToolHeader title={t('calls:tools.summarizer')} />
      <div className="min-h-0 flex-1 overflow-y-auto px-[clamp(16px,3vw,32px)] pb-12 pt-8">
        <div className="mx-auto flex max-w-[760px] flex-col gap-8">
          <ToolCard
            icon={FileText}
            title={t('calls:tools.summarizer')}
            footer={
              <>
                <Button
                  variant="ghost"
                  onClick={() => {
                    setCompany(null);
                    summarize.reset();
                    setOpenId(null);
                  }}
                  disabled={!company && !summarize.data}
                >
                  {t('calls:common.cancel')}
                </Button>
                <Button onClick={() => run()} disabled={!chosen || summarize.isPending}>
                  {t('calls:summarizer.summary')}
                </Button>
              </>
            }
          >
            <div>
              <h3 className="title-font text-xl font-semibold" style={{ color: 'var(--color-text-primary)' }}>
                {t('calls:summarizer.heading')}
              </h3>
              <p className="mt-2 text-sm" style={{ color: 'var(--color-text-secondary)' }}>
                {t('calls:summarizer.description')}
              </p>
            </div>
            {noSource ? <Notice tone="neutral">{t('calls:calendar.noSource')}</Notice> : null}
            <div>
              <FieldLabel htmlFor={`${base}-ticker`}>{t('calls:summarizer.ticker')}</FieldLabel>
              <TickerPicker id={`${base}-ticker`} value={company} onChange={setCompany} />
            </div>
            <div>
              <FieldLabel htmlFor={`${base}-call`}>{t('calls:summarizer.transcript')}</FieldLabel>
              <Select
                id={`${base}-call`}
                value={chosen ? callKey(chosen) : ''}
                onChange={(e) => setCall(e.target.value)}
                disabled={!company || refs.isLoading || calls.length === 0}
                style={{ height: 40 }}
              >
                {!company ? (
                  <option value="">{t('calls:summarizer.transcriptPlaceholder')}</option>
                ) : refs.isLoading ? (
                  <option value="">{t('calls:summarizer.loadingCalls')}</option>
                ) : calls.length === 0 ? (
                  <option value="">{t('calls:summarizer.noDocuments')}</option>
                ) : (
                  calls.map((c) => (
                    <option key={callKey(c)} value={callKey(c)}>
                      {c.label}
                      {c.date ? ` · ${formatCalendarDay(c.date, locale)}` : ''}
                    </option>
                  ))
                )}
              </Select>
              {refs.error ? <ErrorText>{formatApiErrorDetail(refs.error, t)}</ErrorText> : null}
            </div>
            <LanguageField value={language} onChange={setLanguage} />
            <GuideField value={guide} onChange={setGuide} />
            {summarize.isPending ? (
              <Working label={t('calls:summarizer.working', { label: chosen ? `${company?.symbol} Q${chosen.quarter} ${chosen.year}` : '' })} />
            ) : null}
            {summarize.error ? <ErrorText>{formatApiErrorDetail(summarize.error, t)}</ErrorText> : null}
          </ToolCard>

          {shown ? (
            <SummaryView
              summary={shown}
              regenerating={summarize.isPending}
              onRegenerate={openId ? undefined : () => run(true)}
            />
          ) : openId && opened.isLoading ? (
            <SkeletonBar className="block h-64 w-full rounded-xl" />
          ) : null}

          <section aria-labelledby={`${base}-recent`} className="flex flex-col gap-3">
            <h2 id={`${base}-recent`} className="title-font text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
              {t('calls:summarizer.recent')}
            </h2>
            <RecentSummaries onOpen={setOpenId} />
          </section>
        </div>
      </div>
    </>
  );
}

export default CallSummarizer;
