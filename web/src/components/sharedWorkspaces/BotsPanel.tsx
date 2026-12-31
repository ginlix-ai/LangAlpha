/**
 * The Bots panel of a shared workspace's chat, and of the workspace itself:
 * an `@` field that adds one of the person's own bots, then the bots that are
 * there, each of the person's own with a menu of where it is. A popover on a
 * desktop, a bottom sheet on a phone. It draws what its host hands it and
 * says what was picked; the hosts (`BotsPanelButton.tsx`) read the bots and
 * move them.
 */
import { useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Bot, ChevronDown } from 'lucide-react';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { useIsMobile } from '@/hooks/useIsMobile';
import { cn } from '@/lib/utils';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import { OwnedBotAvatar, type BotOwnerFace } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import { LookupFailure } from './LookupFailure';
import { MentionField } from './MentionField';
import type { StoredBotLook } from '@/types/bots';

/** Where one of the person's bots is, as its menu offers it: this chat, the
 *  whole workspace, some chats of it (the workspace panel's), or out. */
export type PanelPlace = 'chat' | 'workspace' | 'chats' | 'out';

export interface PanelBot {
  bot_id: string;
  name: string;
  handle: string;
  /** The person's own, which they may move. */
  mine: boolean;
  /** Its owner's name, for another person's. */
  ownerName: string | null;
  /** Its owner's picture, badged on another person's bot where more than one
   *  person's bots are listed (a chat's panel, where the person's own carry
   *  none); absent where all are the person's. */
  owner?: BotOwnerFace | null;
  place: PanelPlace;
  /** The places its menu offers, `place` among them. */
  options: readonly PanelPlace[];
  /** The chats it is in, for `chats`. */
  chatCount?: number;
  /** Its look as its owner set it, as the server sends it; none draws one
   *  from its name. */
  avatar?: StoredBotLook;
}

/** A bot the field can add. */
export interface AddableBot {
  bot_id: string;
  name: string;
  handle: string;
  /** A bot's own record carries its look here. */
  settings?: { avatar?: StoredBotLook };
}

/** Rows the field shows at once; typing finds the rest. */
const SHOWN = 4;

export interface BotsPanelProps {
  title: string;
  bots: readonly PanelBot[];
  /** The person's bots the field can add; null shows no field, for someone
   *  who may not bring bots here. */
  addable: readonly AddableBot[] | null;
  /** Lists the bots in every chat of the workspace under a heading of their
   *  own: a chat's panel, where the rest were added to that chat. */
  split?: boolean;
  /** Said while no bot is listed, or none was added to this chat. */
  empty: string;
  /** A move in flight, for that bot's id. */
  busyId: string | null;
  /** What last failed, said in the panel. */
  failure: string | null;
  loadFailed: boolean;
  onRetry: () => void;
  onAdd: (bot: AddableBot) => void;
  onMove: (bot: PanelBot, place: PanelPlace) => void;
}

function PanelBody({ title, titleId, bots, addable, split, empty, busyId, failure, loadFailed, onRetry, onAdd, onMove, phone }: BotsPanelProps & {
  titleId: string;
  phone: boolean;
}) {
  const { t } = useTranslation();
  const fieldId = useId();
  const [query, setQuery] = useState('');
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const q = query.trim().replace(/^@/, '').toLowerCase();
  const found = (addable ?? []).filter((b) => !q || b.name.toLowerCase().includes(q) || b.handle.toLowerCase().includes(q));
  const placeLabel = (bot: PanelBot, place: PanelPlace) => {
    const everywhere = bot.place === 'workspace';
    if (place === 'chat') return t(everywhere ? 'workspaces:sharedWorkspace.bots.onlyThisChat' : 'workspaces:sharedWorkspace.bots.thisChat');
    if (place === 'workspace') return t('workspaces:sharedWorkspace.bots.everyChat');
    if (place === 'chats') return t('workspaces:sharedWorkspace.bots.inChats', { count: bot.chatCount ?? 0 });
    return t(everywhere ? 'workspaces:sharedWorkspace.bots.takeOutEverywhere' : 'workspaces:sharedWorkspace.bots.takeOut');
  };
  // In a chat, the bots someone added to it apart from those in every chat:
  // the second kind is here though nobody added it.
  const everywhere = split ? bots.filter((b) => b.place === 'workspace') : [];
  const sections = !everywhere.length
    ? [{ id: 'all', heading: null, bots }]
    : [
      { id: 'added', heading: t('workspaces:sharedWorkspace.bots.addedHere'), bots: bots.filter((b) => b.place !== 'workspace') },
      { id: 'everywhere', heading: t('workspaces:sharedWorkspace.bots.everyChatHeading'), bots: everywhere },
    ];
  // The row a bot was taken out from goes, and focus with it: the panel keeps it.
  const keepFocus = () => root.current?.closest<HTMLElement>('[role=dialog]')?.focus();
  const row = (bot: PanelBot) => (
    <li
      key={bot.bot_id}
      className={cn('flex min-w-0 items-center gap-3 border-t py-2.5 first:border-t-0 first:pt-0 last:pb-0', phone && 'gap-2.5')}
      style={{ borderColor: 'var(--color-border-muted)' }}
      data-testid="bots-panel-row"
    >
      {bot.owner
        ? <OwnedBotAvatar name={bot.name} owner={bot.owner} mine={bot.mine} size={phone ? 32 : 28} look={bot.avatar} />
        : <BotAvatar name={bot.name} size={phone ? 32 : 28} look={bot.avatar} />}
      <BotName name={bot.name} handle={bot.handle} yours={!!bot.owner && bot.mine} grow />
      {bot.mine ? (
        <Select
          className={cn('w-44 shrink-0', phone && 'w-[12.5rem] [&>select]:h-11')}
          aria-label={t('workspaces:sharedWorkspace.bots.placeLabel', { name: bot.name })}
          value={bot.place}
          disabled={busyId === bot.bot_id}
          onChange={(e) => {
            const next = e.target.value as PanelPlace;
            if (next === bot.place) return;
            if (next === 'out') keepFocus();
            onMove(bot, next);
          }}
        >
          {bot.options.map((place) => <option key={place} value={place}>{placeLabel(bot, place)}</option>)}
        </Select>
      ) : (
        <span className="max-w-[45%] shrink-0 truncate text-xs" style={{ color: 'var(--color-text-secondary)' }}>
          {t('workspaces:sharedWorkspace.bots.ownersBot', { owner: bot.ownerName || t('sharedWorkspace.someone') })}
        </span>
      )}
    </li>
  );
  return (
    <div ref={root} className="flex min-w-0 flex-col" data-testid="bots-panel">
      {phone
        ? <DialogTitle id={titleId} className="mb-3 text-base">{title}</DialogTitle>
        : <h2 id={titleId} className="mb-3 text-sm font-semibold" style={{ color: 'var(--color-text-primary)' }}>{title}</h2>}
      {addable && (
        <div className={cn('flex min-w-0', phone && '[&_[data-slot=input]]:min-h-11')}>
          <label htmlFor={fieldId} className="sr-only">{t('workspaces:sharedWorkspace.bots.addLabel')}</label>
          <MentionField
            id={fieldId}
            label={t('workspaces:sharedWorkspace.bots.addLabel')}
            placeholder={t('workspaces:sharedWorkspace.bots.addPlaceholder')}
            busy={false}
            open={open}
            setOpen={setOpen}
            value={query}
            onChange={setQuery}
            optionClassName={phone ? 'min-h-11' : undefined}
            empty={!addable.length ? t('workspaces:sharedWorkspace.bots.allHere') : q && !found.length ? t('workspaces:sharedWorkspace.bots.noMatch') : undefined}
            onPick={(id) => {
              const bot = addable.find((b) => b.bot_id === id);
              setQuery('');
              if (bot) onAdd(bot);
            }}
            options={found.slice(0, q ? 8 : SHOWN).map((bot) => ({
              id: bot.bot_id,
              content: (
                <>
                  <BotAvatar name={bot.name} size={22} look={bot.settings?.avatar} />
                  <BotName name={bot.name} handle={bot.handle} />
                  <span className="ml-auto shrink-0 ps-2 text-xs" style={{ color: 'var(--color-text-secondary)' }}>{t('workspaces:sharedWorkspace.bots.add')}</span>
                </>
              ),
            }))}
          >
            <span aria-hidden className="ps-1.5 font-mono text-sm" style={{ color: 'var(--color-text-tertiary)' }}>@</span>
          </MentionField>
        </div>
      )}
      {loadFailed ? (
        <div className="mt-3"><LookupFailure message={t('workspaces:sharedWorkspace.bots.loadFailed')} busy={false} retry={onRetry} /></div>
      ) : bots.length === 0 ? (
        <p className="mt-3 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{empty}</p>
      ) : (
        sections.map((section, n) => (
          <section key={section.id} className={cn('min-w-0', (addable || n > 0) && 'mt-4')} data-testid={`bots-panel-${section.id}`}>
            {section.heading && (
              <h3 id={`${titleId}-${section.id}`} className="mb-2 text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>{section.heading}</h3>
            )}
            {section.bots.length ? (
              <ul className="flex min-w-0 flex-col" aria-label={section.heading ? undefined : title} aria-labelledby={section.heading ? `${titleId}-${section.id}` : undefined}>
                {section.bots.map(row)}
              </ul>
            ) : (
              <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{empty}</p>
            )}
          </section>
        ))
      )}
      {failure && <p role="alert" className="mt-2 text-xs" style={{ color: 'var(--color-loss)' }}>{failure}</p>}
    </div>
  );
}

function focusPanel(e: Event) {
  e.preventDefault();
  (e.currentTarget as HTMLElement | null)?.focus({ preventScroll: true });
}

/** A bot's name, kept whole, then its handle, which gives way first. */
function BotName({ name, handle, yours, grow }: { name: string; handle: string; yours?: boolean; grow?: boolean }) {
  const { t } = useTranslation();
  return (
    <span className={cn('flex min-w-0 items-baseline gap-1.5', grow && 'flex-1')}>
      <span className="max-w-[12rem] shrink-0 truncate text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>{name}</span>
      <span className="min-w-0 truncate font-mono text-xs" style={{ color: 'var(--color-text-tertiary)' }}>@{handle}</span>
      {/* Told by carrying no owner's badge; said to a screen reader. */}
      {yours && <span className="sr-only">{t('bots:threadPost.yourBot')}</span>}
    </span>
  );
}

/** The button that opens the panel, "Bots N" ("Bots" for none), and the panel: a popover on a
 *  desktop, a bottom sheet on a phone. It opens on the panel itself, so the
 *  field's list does not cover the bots before anyone asks for it. */
export function BotsPanel({ count, buttonClassName, asCount = false, align = 'start', ...panel }: BotsPanelProps & {
  count: number;
  buttonClassName: string;
  /** The button is an icon and the number, its words kept as its name. */
  asCount?: boolean;
  align?: 'start' | 'center' | 'end';
}) {
  const { t } = useTranslation();
  const phone = useIsMobile();
  const label = count ? t('workspaces:sharedWorkspace.bots.button', { count }) : t('workspaces:sharedWorkspace.bots.buttonNone');
  const [open, setOpen] = useState(false);
  const titleId = useId();
  const button: ReactNode = (
    <button
      type="button"
      className={buttonClassName}
      aria-label={asCount ? label : undefined}
      title={asCount ? label : undefined}
      aria-haspopup="dialog"
      aria-expanded={open}
      data-state={open ? 'open' : 'closed'}
      onClick={phone ? () => setOpen(true) : undefined}
      data-testid="bots-panel-button"
    >
      {asCount && count ? <><Bot aria-hidden className="h-3.5 w-3.5 shrink-0" /><span aria-hidden className="tabular-nums">{count}</span></> : <span>{label}</span>}
      <ChevronDown aria-hidden className="h-3 w-3 shrink-0" />
    </button>
  );
  if (phone) {
    return (
      <>
        {button}
        <Dialog open={open} onOpenChange={setOpen}>
          <DialogContent aria-labelledby={titleId} onOpenAutoFocus={focusPanel}>
            <PanelBody {...panel} titleId={titleId} phone />
          </DialogContent>
        </Dialog>
      </>
    );
  }
  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>{button}</PopoverTrigger>
      <PopoverContent
        role="dialog"
        aria-labelledby={titleId}
        align={align}
        sideOffset={6}
        collisionPadding={12}
        tabIndex={-1}
        onOpenAutoFocus={focusPanel}
        className="w-[min(26rem,calc(100vw-1.5rem))] p-4"
      >
        <PanelBody {...panel} titleId={titleId} phone={false} />
      </PopoverContent>
    </Popover>
  );
}
