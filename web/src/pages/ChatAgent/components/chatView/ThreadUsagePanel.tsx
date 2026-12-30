import { Fragment, useId, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, ChevronDown, ChevronRight, Database, GitFork, Globe, type LucideIcon, MessageSquare, Monitor } from 'lucide-react';
import { usePortalHost } from '@/components/AccountPortal/PortalHost';
import { Button } from '@/components/ui/button';
import { Disclosure } from '@/components/ui/Disclosure';
import { InfoHint } from '@/components/ui/info-hint';
import { PopoverClose } from '@/components/ui/popover';
import { SkeletonBar } from '@/components/ui/skeleton';
import { isPlatformMode } from '@/config/hostMode';
import { useLocale } from '@/hooks/useLocale';
import { useModelName, usePaidByLabel } from '@/hooks/useModelName';
import { isDesktopShell } from '@/lib/desktop';
import { compactNumber, formatSpendUsd, integer, oneDecimal, percent } from '@/lib/format';
import { deploymentPayer, payerLabel } from '@/lib/modelPayer';
import { cn } from '@/lib/utils';
import type { BotUsage, ThreadUsage, ThreadUsageModel, ThreadUsageSubagent, UsageBillingType, UsageShare, UsageTotals } from '../../utils/api';
import { isBotUsage, isOwnPaid, ownKind, summarizeThreadUsage, type OwnUsage, type ThreadUsageSummary } from '../../utils/threadUsage';
import { knownTier, tierLabel } from '../tierUi';
import { useDeploymentSpend } from './useDeploymentSpend';

/* A hue per kind of token, so a legend row finds its stretch of the bar. They
   name a kind and never a state. */
const TOKEN_PARTS = [
  { key: 'cached', fill: 'bg-(--color-chart-3)' },
  { key: 'cache_write', fill: 'bg-(--color-chart-2)' },
  { key: 'input', fill: 'bg-(--color-chart-1)' },
  { key: 'output', fill: 'bg-(--color-chart-7)' },
] as const;

/** Models a preview names before it counts the rest. */
const PREVIEW_MODELS = 3;

/** A rule from edge to edge of the popover, whose padding is `p-3`. */
const RULE = '-mx-3 border-t border-(--color-border-muted) px-3';

/**
 * The bar's usage popover body: what the thread has used and what it cost,
 * over every run. It opens on the two figures the bar shows, each with the
 * line that qualifies it, then lists what they are made of. Where the account's
 * usage page can show the thread (`detailsUrl`) this is a preview: a line for
 * each thing used, and a link there for the rest. Where there is no such page
 * the panel holds the whole of it. What the next
 * reply will send is the context ring's, so nothing here is about the window.
 * The totals are the thread's finished runs, read from the server; a run still
 * going is counted once it settles, which a note says while one is.
 *
 * One rule tells the two kinds of cost apart: what was charged here is in ink,
 * and what the user's own key or plan served, which their provider billed, is
 * a muted "≈" beside who paid.
 *
 * In a bot's own chat the figures are all the bot has used, and the list opens
 * on how they split between the chat and the threads it handed work to.
 */
export function ThreadUsagePanel({ usage, detailsUrl, running, failed, onRetry }: {
  usage: ThreadUsage | BotUsage | undefined;
  /** This thread, or this bot, on the account's usage page; null where there is none. */
  detailsUrl: string | null;
  running: boolean;
  /** The read failed and there is nothing earlier to show. */
  failed: boolean;
  onRetry: () => void;
}) {
  const { t } = useTranslation();
  if (!usage && failed) {
    return (
      <div role="alert" className="flex items-center justify-between gap-3">
        <span className="text-(--color-text-secondary)">{t('chatView:chat.usagePanel.failed')}</span>
        <Button size="sm" variant="outline" onClick={onRetry}>{t('common.retry')}</Button>
      </div>
    );
  }
  if (!usage) return <PanelSkeleton />;

  const { tokens, credits_per_usd: creditsPerUsd } = usage;
  const bot = isBotUsage(usage) ? usage : null;
  const subagents = isBotUsage(usage) ? [] : usage.subagents;
  const summary = summarizeThreadUsage(usage);
  return (
    <div className="flex min-h-0 flex-col">
      {bot && <p className="mb-1 wrap-anywhere text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.bot.scope', { name: bot.name })}</p>}
      <Headline total={tokens.total} summary={summary} creditsPerUsd={creditsPerUsd} />
      {tokens.total > 0 && <TokenParts tokens={tokens} />}
      {summary.own && <OwnAccounts own={summary.own} charged={summary.charged !== null} />}
      {running && <p className="mt-2.5 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.runningNote')}</p>}
      <div className={cn(RULE, '-mb-3 mt-3 min-h-0 overflow-y-auto py-2')}>
        <Items summary={summary} creditsPerUsd={creditsPerUsd} bot={bot} preview={detailsUrl !== null} />
        {detailsUrl === null && subagents.length > 0 && <Subagents subagents={subagents} creditsPerUsd={creditsPerUsd} />}
        {detailsUrl === null && bot && bot.handed_off.thread_count > 0 && <BotThreads work={bot.handed_off} creditsPerUsd={creditsPerUsd} />}
      </div>
      {detailsUrl !== null && <DetailsLink href={detailsUrl} />}
    </div>
  );
}

/** To this thread on the account's usage page, which opens in Settings where
 *  the portal's pages do, and otherwise in a tab of its own so the chat stays. */
function DetailsLink({ href }: { href: string }) {
  const { t } = useTranslation();
  const newTab = usePortalHost() === null && !isDesktopShell();
  const Icon = newTab ? ArrowUpRight : ChevronRight;
  return (
    <PopoverClose asChild>
      <a
        href={href}
        {...(newTab && { target: '_blank', rel: 'noopener noreferrer' })}
        className={cn(RULE, '-mb-3 mt-3 flex flex-none items-center justify-between gap-3 rounded-b-xl py-2.5 text-(--color-text-secondary) outline-hidden transition-colors hover:bg-foreground/5 hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring')}
      >
        {t('chatView:chat.usagePanel.details')}
        <Icon aria-hidden="true" className="size-3.5 flex-none text-(--color-text-tertiary)" />
      </a>
    </PopoverClose>
  );
}

/** The bar's two figures: tokens, with how much came from cache, and what was
 *  charged. */
function Headline({ total, summary: { hit, charged }, creditsPerUsd }: {
  total: number;
  summary: ThreadUsageSummary;
  creditsPerUsd: number;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const spend = useDeploymentSpend(creditsPerUsd);
  return (
    <>
      <div className="flex flex-wrap justify-between gap-x-4 whitespace-nowrap text-base font-medium">
        <p>{t('chatView:chat.statusBar.tokens', { amount: compactNumber(total, locale) })}</p>
        {charged !== null && <p>{spend(charged)}</p>}
      </div>
      {hit !== null && (
        <p className="mt-0.5 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.cacheHit', { percent: percent(hit, locale) })}</p>
      )}
    </>
  );
}

/** What the user's own accounts served, in a row of its own that says whose
 *  they are: under the charge it read as the same amount in dollars. */
function OwnAccounts({ own, charged }: { own: OwnUsage; charged: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const noteId = useId();
  const whose = t(`chatView:chat.usagePanel.own.whose.${own.kind}`);
  return (
    <div className={cn(RULE, 'mt-3 pt-2.5')}>
      <div className="flex flex-wrap justify-between gap-x-4">
        <p className="flex min-w-0 items-center gap-1">
          <span className="min-w-0">{whose}</span>
          <InfoHint name={whose} id={noteId}>{t(`chatView:chat.usagePanel.own.note.${own.kind}`)}</InfoHint>
        </p>
        <p className="ml-auto whitespace-nowrap text-(--color-text-secondary)">
          {t('chatView:chat.usagePanel.own.value', { amount: formatSpendUsd(own.valueUsd, locale) })}
        </p>
      </div>
      {charged && (
        <p className="text-(--color-text-tertiary)">
          {t(isPlatformMode ? 'chatView:chat.usagePanel.own.notCredits' : 'chatView:chat.usagePanel.own.notCost')}
        </p>
      )}
    </div>
  );
}

/** What kinds of token the total is made of. */
function TokenParts({ tokens }: { tokens: UsageTotals['tokens'] }) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <>
      <div className="mt-3 flex h-1.5 gap-px overflow-hidden rounded-full bg-(--color-border-muted)">
        {TOKEN_PARTS.map(({ key, fill }) => (
          <div key={key} className={cn('h-full', fill)} style={{ width: `${(tokens[key] / tokens.total) * 100}%` }} />
        ))}
      </div>
      <dl className="mt-2 flex flex-wrap justify-between gap-x-2 gap-y-1">
        {TOKEN_PARTS.map(({ key, fill }) => (
          <div key={key} className="whitespace-nowrap">
            <dt className="flex items-center gap-1.5 text-(--color-text-tertiary)">
              <span aria-hidden="true" className={cn('size-1.5 flex-none rounded-full', fill)} />
              {t(`chatView:chat.usagePanel.parts.${key}`)}
            </dt>
            <dd className="pl-3 text-(--color-text-secondary)">{compactNumber(tokens[key], locale)}</dd>
          </div>
        ))}
      </dl>
    </>
  );
}

/** What the figures are made of: the models, then what the agent used beside
 *  them, which is web calls, paid data and the computer's time. */
function Items({ summary: { models, tools, vendors, computers }, creditsPerUsd, bot, preview }: {
  summary: ThreadUsageSummary;
  creditsPerUsd: number;
  bot: BotUsage | null;
  /** A line each, without what the line is made of. */
  preview: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const modelName = useModelName();
  const paidBy = usePaidByLabel();
  const spend = useDeploymentSpend(creditsPerUsd);
  const computerTime = useComputerTime();
  const computerNoteId = useId();
  const besides = !!tools || vendors.length > 0 || computers.length > 0;
  const cost = useShareCost(creditsPerUsd);
  const split = bot !== null && bot.handed_off.thread_count > 0;
  if (models.length === 0 && !besides) {
    return <p className="py-1 text-(--color-text-tertiary)">{t('chatView:chat.usagePanel.empty')}</p>;
  }

  const calls = (count: number) => (count > 0 ? t('chatView:chat.usagePanel.calls', { count, amount: integer(count, locale) }) : '');
  // A part wraps whole, so no count is left without its name.
  const parts = (rows: [name: string, count: number][]) => preview ? undefined : rows.map(([name, count], i) => (
    <Fragment key={name}>
      {i > 0 && ' · '}
      <span className="inline-block max-w-full">{t('chatView:chat.usagePanel.countOf', { name, amount: integer(count, locale) })}</span>
    </Fragment>
  ));
  const named = preview && models.length > PREVIEW_MODELS + 1 ? models.slice(0, PREVIEW_MODELS) : models;
  const rest = models.slice(named.length);
  // The sizes are the full list's to tell apart.
  const sizes = preview && computers.length > 0
    ? [{ resource_tier: null, seconds: computers.reduce((n, c) => n + c.seconds, 0) }]
    : computers;
  const tag = ({ billing_type: billing, model }: ThreadUsageModel) => {
    if (billing === 'platform') return undefined;
    if (billing === 'member') return t('chatView:chat.usagePanel.sections.members');
    return paidBy(billing, model);
  };

  return (
    <UsageTable>
      {split && (
        <tbody>
          <UsageRow
            icon={MessageSquare}
            name={t('chatView:chat.usagePanel.bot.chat')}
            used={compactNumber(bot.conversation.tokens, locale)}
            {...cost(bot.conversation)}
          />
          <UsageRow
            icon={GitFork}
            name={t('chatView:chat.usagePanel.bot.threads', {
              count: bot.handed_off.thread_count, amount: integer(bot.handed_off.thread_count, locale),
            })}
            used={compactNumber(bot.handed_off.tokens, locale)}
            {...cost(bot.handed_off)}
          />
        </tbody>
      )}
      {models.length > 0 && (
        <tbody className={split ? GROUP : undefined}>
          {named.map((m) => (
            <UsageRow
              key={`${m.model}:${m.billing_type}`}
              name={modelName(m.model)}
              tag={tag(m)}
              used={compactNumber(m.tokens, locale)}
              charged={m.billing_type === 'platform' ? spend(m.charged_credits) : undefined}
              // What another member spent is theirs to see.
              estimateUsd={isOwnPaid(m.billing_type) ? m.list_value_usd : undefined}
            />
          ))}
          {rest.length > 0 && (
            <UsageRow
              name={t('chatView:chat.usagePanel.moreModels', { count: rest.length, amount: integer(rest.length, locale) })}
              used={compactNumber(rest.reduce((n, m) => n + m.tokens, 0), locale)}
            />
          )}
        </tbody>
      )}
      {besides && (
        <tbody className={split || models.length > 0 ? GROUP : undefined}>
          {tools && (
            <UsageRow
              icon={Globe}
              name={t('chatView:chat.usagePanel.sections.tools')}
              detail={parts(tools.kinds.map(([kind, count]) => [t(`chatView:chat.usagePanel.toolKinds.${kind}`), count]))}
              used={calls(tools.calls)}
              charged={spend(tools.credits)}
            />
          )}
          {vendors.map((v) => (
            <UsageRow
              key={v.vendor}
              icon={Database}
              name={v.label}
              detail={parts(v.parts.map(({ name, count }) => ['channel' in name
                ? t(`chatView:chat.usagePanel.dataChannels.${name.channel}`, { defaultValue: name.channel })
                : t(`chatView:chat.usagePanel.dataTools.${name.tool}`, { defaultValue: name.tool }), count]))}
              used={calls(v.calls)}
              charged={spend(v.credits)}
            />
          ))}
          {/* Time alone: no charge for a computer is any one thread's. */}
          {sizes.map((c, i) => {
            const tier = knownTier(c.resource_tier);
            const name = t('chatView:chat.usagePanel.computer');
            return (
              <UsageRow
                key={c.resource_tier ?? ''}
                icon={Monitor}
                name={name}
                tag={tier ? tierLabel(t, tier) : undefined}
                hint={!preview && i === 0 && <InfoHint name={name} id={computerNoteId}>{t(bot ? 'chatView:chat.usagePanel.bot.computerNote' : 'chatView:chat.usagePanel.computerNote')}</InfoHint>}
                time={computerTime(c.seconds)}
              />
            );
          })}
        </tbody>
      )}
    </UsageTable>
  );
}

/** A share's cost as a row takes it: what was charged and, on the line under
 *  it, what the user's own accounts served of it. */
function useShareCost(creditsPerUsd: number) {
  const { t } = useTranslation();
  const locale = useLocale();
  const spend = useDeploymentSpend(creditsPerUsd);
  return ({ charged_credits: charged, own_value_usd: value, billing_types: billing }: UsageShare) => {
    const kind = ownKind(billing);
    return {
      charged: spend(charged),
      detail: kind && value > 0 ? t('chatView:chat.usagePanel.own.share', {
        whose: t(`chatView:chat.usagePanel.own.whose.${kind}`),
        value: t('chatView:chat.usagePanel.own.value', { amount: formatSpendUsd(value, locale) }),
      }) : undefined,
    };
  };
}

/** Reads a stretch of computer time in the one unit that fits it, as a bill
 *  would: "20 min", "1.5 hr". */
function useComputerTime(): (seconds: number) => string {
  const { t } = useTranslation();
  const locale = useLocale();
  return (seconds) => {
    const minutes = Math.round(seconds / 60);
    if (minutes < 1) return t('chatView:chat.usagePanel.time.underMinute');
    if (minutes < 60) return t('chatView:chat.usagePanel.time.minutes', { amount: integer(minutes, locale) });
    return t('chatView:chat.usagePanel.time.hours', { amount: oneDecimal(seconds / 3600, locale) });
  };
}

/** A group's rule and the room around it, on its first row and the last of
 *  the group before. */
const GROUP = 'border-t border-(--color-border-muted) [&>tr:first-child>*]:pt-2.5';

/** Rows under one set of columns. The columns are named for a screen reader
 *  alone: each figure on screen carries its unit or sits beside one that does. */
function UsageTable({ children }: { children: ReactNode }) {
  const { t } = useTranslation();
  return (
    <table className="w-full border-collapse [&>tbody:not(:last-child)>tr:last-child>*]:pb-2.5">
      <thead className="sr-only">
        <tr>
          <th scope="col">{t('chatView:chat.usagePanel.item')}</th>
          <th scope="col">{t('chatView:chat.usagePanel.usage')}</th>
          <th scope="col">{t('chatView:chat.usagePanel.cost')}</th>
        </tr>
      </thead>
      {children}
    </table>
  );
}

function UsageRow({ icon: Icon, name, tag, hint, detail, used, charged, estimateUsd, time }: {
  icon?: LucideIcon;
  name: string;
  /** Who paid, or the size: muted beside the name. */
  tag?: string;
  hint?: ReactNode;
  /** A muted line under the row, as wide as the whole of it. */
  detail?: ReactNode;
  used?: string;
  /** What was charged here, in ink. */
  charged?: string;
  /** The list price of what the user's own provider billed, muted. */
  estimateUsd?: number;
  /** The row's figure where it is time, not money: it takes both columns. */
  time?: string;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const hasDetail = !!detail && !(Array.isArray(detail) && detail.length === 0);
  return (
    <>
      {/* Top, not baseline: a row led by an icon takes its baseline from the icon. */}
      <tr className={cn('align-top', hasDetail && '[&>*]:pb-0')}>
        {/* max-w-0 with w-full: the name takes what the figures leave and
            wraps there, where a table would otherwise widen for it. */}
        <th scope="row" className="w-full max-w-0 py-1 text-left font-normal">
          <span className="flex items-start gap-1.5">
            {Icon && <Icon aria-hidden="true" className="mt-px size-3.5 flex-none text-(--color-text-tertiary)" />}
            {/* A tag that does not fit beside the name goes under it whole. */}
            <span className="flex min-w-0 flex-wrap gap-x-1.5">
              <span className="line-clamp-3 min-w-0 wrap-anywhere" title={name}>{name}</span>
              {(tag || hint) && (
                <span className="flex min-w-0 items-center gap-1.5 text-(--color-text-tertiary)">
                  {tag && <span className="min-w-0 wrap-anywhere">{tag}</span>}
                  {hint}
                </span>
              )}
            </span>
          </span>
        </th>
        {time !== undefined ? (
          <td colSpan={2} className="whitespace-nowrap py-1 pl-3 text-right">{time}</td>
        ) : (
          <>
            <td className="whitespace-nowrap py-1 pl-3 text-right text-(--color-text-tertiary)">{used}</td>
            <td className={cn('whitespace-nowrap py-1 pl-4 text-right', charged === undefined && 'text-(--color-text-tertiary)')}>
              {charged ?? (estimateUsd !== undefined
                && t('chatView:chat.usagePanel.estimate', { amount: formatSpendUsd(estimateUsd, locale) }))}
            </td>
          </>
        )}
      </tr>
      {hasDetail && (
        <tr>
          <td colSpan={3} className={cn('max-w-0 pb-1 pt-0.5 wrap-anywhere text-(--color-text-tertiary)', Icon && 'pl-5')}>{detail}</td>
        </tr>
      )}
    </>
  );
}

/** The subagents' share of the figures above, folded: it is the same usage
 *  cut by task, so its rows add nothing to the total. */
function Subagents({ subagents, creditsPerUsd }: { subagents: ThreadUsageSubagent[]; creditsPerUsd: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const spend = useDeploymentSpend(creditsPerUsd);
  return (
    <Folded
      label={t('chatView:chat.usagePanel.subagentCount', { count: subagents.length, amount: integer(subagents.length, locale) })}
      tokens={subagents.reduce((n, s) => n + s.tokens, 0)}
    >
      {subagents.map((s) => (
        <UsageRow
          key={s.task_id}
          name={s.description || s.subagent_type || t('chatView:chat.usagePanel.subagent')}
          detail={<SubagentPayer row={s} />}
          used={compactNumber(s.tokens, locale)}
          charged={s.charged_credits > 0 || s.billing_types.includes('platform') ? spend(s.charged_credits) : undefined}
          estimateUsd={s.billing_types.some(isOwnPaid) ? s.list_value_usd : undefined}
        />
      ))}
    </Folded>
  );
}

/** The threads a bot handed work to, folded: each a part of the total. */
function BotThreads({ work, creditsPerUsd }: { work: BotUsage['handed_off']; creditsPerUsd: number }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const cost = useShareCost(creditsPerUsd);
  const unnamed = work.thread_count - work.deleted.thread_count - work.threads.length;
  return (
    <Folded label={t('chatView:chat.usagePanel.bot.byThread')} tokens={work.tokens}>
      {work.threads.map((thread) => (
        <UsageRow
          key={thread.thread_id}
          name={thread.title || t('chatView:chat.usagePanel.bot.untitled')}
          used={compactNumber(thread.tokens, locale)}
          {...cost(thread)}
        />
      ))}
      {unnamed > 0 && (
        <UsageRow name={t('chatView:chat.usagePanel.bot.unnamed', { count: unnamed, amount: integer(unnamed, locale) })} />
      )}
      {work.deleted.thread_count > 0 && (
        <UsageRow
          name={t('chatView:chat.usagePanel.bot.deleted', {
            count: work.deleted.thread_count, amount: integer(work.deleted.thread_count, locale),
          })}
          used={compactNumber(work.deleted.tokens, locale)}
          {...cost(work.deleted)}
        />
      )}
    </Folded>
  );
}

function Folded({ label, tokens, children }: { label: string; tokens: number; children: ReactNode }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [open, setOpen] = useState(false);
  const id = useId();
  return (
    <div className="mt-1.5 border-t border-(--color-border-muted) pt-1.5">
      <button
        type="button"
        aria-expanded={open}
        aria-controls={id}
        onClick={() => setOpen(!open)}
        className="tap-target flex w-full items-center gap-1.5 rounded-md py-1 text-left outline-hidden focus-visible:ring-2 focus-visible:ring-ring"
      >
        <ChevronDown aria-hidden="true" className={cn('size-3.5 flex-none text-(--color-text-tertiary) transition-transform', !open && '-rotate-90')} />
        <span className="min-w-0 flex-1">{label}</span>
        <span className="flex-none text-(--color-text-tertiary)">
          {t('chatView:chat.usagePanel.included', { amount: compactNumber(tokens, locale) })}
        </span>
      </button>
      <Disclosure id={id} open={open} className="pl-5">
        <UsageTable><tbody>{children}</tbody></UsageTable>
      </Disclosure>
    </div>
  );
}

/** A subagent's type and who paid for its calls, in the words the model menu
 *  uses. The wire names no plan, so a plan is the generic "Your plan". */
function SubagentPayer({ row }: { row: ThreadUsageSubagent }) {
  const { t } = useTranslation();
  const label = (b: UsageBillingType) => {
    if (b === 'platform') return payerLabel(t, deploymentPayer());
    if (b === 'byok') return payerLabel(t, 'own_key');
    return t('chatView:chat.usagePanel.payers.oauth');
  };
  // Another member's task comes with no payer: whose spend it was is theirs.
  const kinds = row.billing_types.filter((b) => b !== 'member');
  const payer = kinds.length === 0 ? null : kinds.length === 1 ? label(kinds[0]) : t('chatView:chat.usagePanel.payers.mixed');
  return <>{[row.subagent_type, payer].filter(Boolean).join(' · ')}</>;
}

function PanelSkeleton() {
  const { t } = useTranslation();
  return (
    <div aria-busy="true" aria-label={t('chatView:chat.usagePanel.loading')} className="flex flex-col gap-3">
      <div className="flex justify-between">
        <SkeletonBar className="w-28" />
        <SkeletonBar className="w-20" />
      </div>
      <div className="h-1.5 rounded-full bg-(--color-border-muted)" />
      <div className={cn(RULE, 'flex flex-col gap-3 pt-3')}>
        {[0, 1, 2].map((i) => <SkeletonBar key={i} className="w-full" />)}
      </div>
    </div>
  );
}
