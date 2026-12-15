import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { ChevronRight, MessageSquare, RefreshCw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Disclosure } from '@/components/ui/Disclosure';
import { useLocale } from '@/hooks/useLocale';
import { formatCalendarDay } from '@/lib/format';
import type { DeskPlan } from '../api';
import { useDeletePlan, useDeskPrice, useSetPlanStatus } from '../hooks';
import { isExpired } from '../levels';
import { useAskInChat } from './askInChat';
import { decimalsOf, formatAway, formatLevel } from './numbers';
import { SetupRow } from './SetupRow';

const MONO = { fontFamily: "'JetBrains Mono', 'Menlo', monospace", fontVariantNumeric: 'tabular-nums' } as const;

/** One tracked plan: the instrument and its live price, the call in a line, its setups, and its rules and calendar folded. */
export function PlanCard({ plan, today }: { plan: DeskPlan; today: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const navigate = useNavigate();
  const ask = useAskInChat();
  const setStatus = useSetPlanStatus();
  const remove = useDeletePlan();
  const [open, setOpen] = useState(false);
  const foldId = useId();
  const quote = useDeskPrice(plan.status === 'open' ? plan.quote_symbol : null);
  const price = typeof quote?.price === 'number' ? quote.price : null;
  const change = typeof quote?.change_percent === 'number' ? quote.change_percent / 100 : null;
  const expired = plan.status === 'open' && isExpired(plan.valid_until, today);
  const decimals = decimalsOf(plan.setups.flatMap((s) => [s.entry_low, s.entry_high ?? s.entry_low, s.stop, ...s.targets]));
  const extras = plan.rules.length + plan.events.length;

  return (
    <article
      className="rounded-xl border"
      style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-card)' }}
    >
      <header className="px-5 pt-5 sm:px-6">
        <div className="flex flex-wrap items-start justify-between gap-x-6 gap-y-2">
          <div className="flex min-w-0 flex-wrap items-baseline gap-x-3 gap-y-1">
            <h2 className="title-font text-xl font-semibold" style={{ ...MONO, color: 'var(--color-text-primary)' }}>
              {plan.instrument}
            </h2>
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('desk:plan.meta', { venue: plan.venue, date: formatCalendarDay(plan.valid_until, locale) })}
            </span>
            {expired ? (
              <span className="text-xs" style={{ color: 'var(--color-warning)' }}>
                {t('desk:plan.expired')}
              </span>
            ) : null}
          </div>
          {price != null ? (
            <div className="flex items-baseline gap-2" style={MONO}>
              <span className="text-xl" style={{ color: 'var(--color-text-primary)' }}>
                {formatLevel(price, decimals, locale)}
              </span>
              {change != null ? (
                <span className="text-xs" style={{ color: change >= 0 ? 'var(--color-profit)' : 'var(--color-loss)' }}>
                  {formatAway(change, locale)}
                </span>
              ) : null}
              <span className="text-xs" style={{ color: 'var(--color-text-quaternary)' }}>
                {t('desk:plan.via', { symbol: plan.quote_symbol })}
              </span>
            </div>
          ) : plan.status === 'open' ? (
            <p className="text-xs leading-5" style={{ color: 'var(--color-text-tertiary)' }}>
              {plan.quote_symbol ? t('desk:plan.priceLoading') : t('desk:plan.noFeed', { venue: plan.venue })}
            </p>
          ) : null}
        </div>
        <p className="mt-2 text-[15px] font-medium leading-6" style={{ color: 'var(--color-text-primary)' }}>
          {plan.headline}
        </p>
        <p className="mt-1 text-sm leading-6" style={{ color: 'var(--color-text-secondary)' }}>
          {plan.bias}
        </p>
      </header>

      <ul className="mx-5 mt-2 divide-y sm:mx-6" style={{ borderColor: 'var(--color-border-muted)' }}>
        {plan.setups.map((setup, i) => (
          <SetupRow key={i} setup={setup} index={i} price={price} reference={plan.reference_price} decimals={decimals} expired={expired || plan.status !== 'open'} />
        ))}
      </ul>

      {extras > 0 ? (
        <div className="mx-5 border-t sm:mx-6" style={{ borderColor: 'var(--color-border-muted)' }}>
          <button
            type="button"
            aria-expanded={open}
            aria-controls={foldId}
            onClick={() => setOpen((v) => !v)}
            className="tap-target flex w-full items-center gap-1.5 py-3 text-left text-sm"
            style={{ color: 'var(--color-text-secondary)' }}
          >
            <ChevronRight
              aria-hidden="true"
              className="h-4 w-4 transition-transform"
              style={{ transform: open ? 'rotate(90deg)' : undefined }}
            />
            {t('desk:plan.rulesAndCalendar', { count: extras })}
          </button>
          <Disclosure open={open} id={foldId} className="grid gap-6 pb-5 sm:grid-cols-2">
            {plan.rules.length ? (
              <section>
                <h3 className="mb-2 text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
                  {t('desk:plan.rules')}
                </h3>
                <ul className="list-disc space-y-1.5 pl-4 text-sm leading-6" style={{ color: 'var(--color-text-secondary)' }}>
                  {plan.rules.map((rule, i) => (
                    <li key={i}>{rule}</li>
                  ))}
                </ul>
              </section>
            ) : null}
            {plan.events.length ? (
              <section>
                <h3 className="mb-2 text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
                  {t('desk:plan.calendar')}
                </h3>
                <ul className="space-y-2 text-sm leading-6">
                  {plan.events.map((event, i) => (
                    <li key={i}>
                      <span style={{ ...MONO, color: 'var(--color-text-tertiary)' }} className="text-xs">
                        {event.when}
                      </span>
                      <span className="ml-2" style={{ color: 'var(--color-text-primary)' }}>
                        {event.title}
                      </span>
                      {event.action ? (
                        <span className="block text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                          {event.action}
                        </span>
                      ) : null}
                    </li>
                  ))}
                </ul>
              </section>
            ) : null}
          </Disclosure>
        </div>
      ) : null}

      <footer
        className="flex flex-wrap items-center gap-2 border-t px-5 py-3 sm:px-6"
        style={{ borderColor: 'var(--color-border-muted)' }}
      >
        {plan.thread_id ? (
          <Button variant="ghost" size="sm" onClick={() => navigate(`/chat/t/${plan.thread_id}`)}>
            <MessageSquare aria-hidden="true" className="mr-1.5 h-4 w-4" />
            {t('desk:actions.openChat')}
          </Button>
        ) : null}
        {plan.status === 'open' ? (
          <>
            <Button
              variant="ghost"
              size="sm"
              onClick={() => void ask(t('desk:actions.updatePrompt', { instrument: plan.instrument }), plan.workspace_id)}
            >
              <RefreshCw aria-hidden="true" className="mr-1.5 h-4 w-4" />
              {t('desk:actions.update')}
            </Button>
            <Button
              variant="ghost"
              size="sm"
              className="ml-auto"
              disabled={setStatus.isPending}
              onClick={() => setStatus.mutate({ planId: plan.plan_id, status: 'closed' })}
            >
              {t('desk:actions.close')}
            </Button>
          </>
        ) : (
          <>
            {plan.status === 'closed' ? (
              <Button
                variant="ghost"
                size="sm"
                disabled={setStatus.isPending}
                onClick={() => setStatus.mutate({ planId: plan.plan_id, status: 'open' })}
              >
                {t('desk:actions.reopen')}
              </Button>
            ) : null}
            <Button
              variant="ghost"
              size="sm"
              tone="danger"
              className="ml-auto"
              disabled={remove.isPending}
              onClick={() => remove.mutate(plan.plan_id)}
            >
              {t('desk:actions.delete')}
            </Button>
          </>
        )}
      </footer>
    </article>
  );
}
