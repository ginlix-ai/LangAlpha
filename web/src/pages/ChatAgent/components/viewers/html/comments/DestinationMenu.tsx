import React, { useRef, useState } from 'react';
import { Check, Search, type LucideIcon } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuRadioItem, DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Popover, PopoverAnchor, PopoverContent } from '@/components/ui/popover';
import type { DestinationBot } from '@/types/api';
import type { DestinationSearch } from '../../../artifactComments/useCommentDestinations';
import { BotAvatar } from '../../../bots/BotAvatar';
import { DestinationPicker } from './DestinationPicker';

/** A row's icon in the width of a bot's face, so a menu's names line up under the bots'. */
export function RowIcon({ icon: Icon }: { icon: LucideIcon }): React.ReactElement {
  return (
    <span className="inline-flex w-[18px] shrink-0 justify-center" aria-hidden>
      <Icon className="h-3.5 w-3.5" />
    </span>
  );
}

/** One place comments can go, in its menu's radio group: ticked where they go now. */
export function DestinationRow({ value, ticked, bot, icon, label, tag }: {
  value: string;
  ticked: boolean;
  /** Drawn by its face. */
  bot?: DestinationBot;
  /** What stands where a bot's face would, for a thread listed among bots. */
  icon?: LucideIcon;
  label: string;
  /** Why it is listed. Gives way to the label first, which says what it is. */
  tag?: string | null;
}): React.ReactElement {
  return (
    <DropdownMenuRadioItem value={value} title={label}>
      <Check className="h-3.5 w-3.5 shrink-0" style={{ opacity: ticked ? 1 : 0 }} aria-hidden />
      {bot ? <BotAvatar name={bot.name} look={bot.avatar} size={18} /> : icon && <RowIcon icon={icon} />}
      <span className="min-w-0 truncate">{label}</span>
      {tag && (
        <span className="ml-auto min-w-0 shrink-[100] truncate pl-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {tag}
        </span>
      )}
    </DropdownMenuRadioItem>
  );
}

interface DestinationMenuProps {
  /** The button that opens it. */
  trigger: React.ReactElement;
  /** What the row says ahead of the button. */
  lead?: React.ReactNode;
  className?: string;
  style?: React.CSSProperties;
  align?: 'start' | 'end';
  contentClassName?: string;
  /** Absent where the surface offers no other chat. */
  search?: DestinationSearch | null;
  /** The menu's rows, given the one that opens the search (null without one) to place among them. */
  children: (searchItem: React.ReactNode) => React.ReactNode;
  /** Where the focus goes once the search picked; left out, back to the button. */
  onPicked?: () => void;
}

/**
 * A menu of where a file's comments can go, whose last pick opens a search
 * over all of them in its place: the comment box's "To:" and the file's own
 * in its header.
 */
export function DestinationMenu({
  trigger, lead, className, style, align = 'start', contentClassName, search, children, onPicked,
}: DestinationMenuProps): React.ReactElement {
  const { t } = useTranslation();
  const [searching, setSearching] = useState(false);
  // The menu hands focus back to its trigger as it closes; when it closes
  // for the search, the search field keeps it instead.
  const toSearch = useRef(false);
  const rowRef = useRef<HTMLDivElement>(null);
  const searchRef = useRef<HTMLDivElement>(null);
  // Picked in the search: the caller's own field takes the focus back, so
  // the words can go on and Enter send them.
  const picked = useRef(false);
  // From the pick of "Another chat…" until the field has the focus, the focus
  // passes through the closing menu and the page, which is not leaving it.
  const arriving = useRef(false);
  const label = t(search?.bots.length ? 'pageViewer:comments.otherBotOrChat' : 'pageViewer:comments.otherChat');
  const done = <T,>(onPick: (pick: T) => void) => (pick: T) => {
    picked.current = true;
    setSearching(false);
    onPick(pick);
  };

  return (
    <Popover open={searching && !!search} onOpenChange={setSearching}>
      <PopoverAnchor asChild>
        <div ref={rowRef} className={className} style={style}>
          {lead}
          <DropdownMenu modal={false}>
            <DropdownMenuTrigger asChild>{trigger}</DropdownMenuTrigger>
            <DropdownMenuContent
              align={align}
              className={contentClassName}
              onCloseAutoFocus={(e) => {
                if (!toSearch.current) return;
                toSearch.current = false;
                e.preventDefault();
                // The field asked for the focus as it mounted, while the menu
                // still held it; the menu going leaves it on nothing.
                requestAnimationFrame(() => {
                  searchRef.current?.querySelector('input')?.focus({ preventScroll: true });
                  arriving.current = false;
                });
              }}
            >
              {children(search ? (
                <DropdownMenuItem
                  onSelect={() => {
                    toSearch.current = true;
                    arriving.current = true;
                    setSearching(true);
                  }}
                >
                  {search.bots.length > 0 ? (
                    <>
                      <span className="w-3.5 shrink-0" aria-hidden />
                      <RowIcon icon={Search} />
                    </>
                  ) : <Search className="h-3.5 w-3.5 shrink-0" aria-hidden />}
                  {label}
                </DropdownMenuItem>
              ) : null)}
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </PopoverAnchor>
      {search && (
        <PopoverContent
          align={align}
          side="bottom"
          className="flex w-72 max-w-[calc(100vw-32px)] flex-col overflow-hidden p-0"
          aria-label={label}
          ref={searchRef}
          onCloseAutoFocus={(e) => {
            e.preventDefault();
            if (picked.current) {
              picked.current = false;
              if (onPicked) {
                onPicked();
                return;
              }
            }
            // Tab took the focus on to what follows: it stays there.
            const now = document.activeElement;
            if (!now || now === document.body || searchRef.current?.contains(now)) {
              rowRef.current?.querySelector('button')?.focus({ preventScroll: true });
            }
          }}
          // Focus leaving closes it, as the composer's other searches close.
          onFocusOutside={(e) => {
            const to = e.target;
            if (arriving.current || !(to instanceof Element) || to === document.body) e.preventDefault();
          }}
          // It sits at the end of the page, so Tab would leave the page from
          // it: either way, Tab closes it onto the button, as a menu's does.
          onKeyDown={(e) => {
            if (e.key !== 'Tab') return;
            e.preventDefault();
            setSearching(false);
          }}
          // Words typed go first, as in the app's other searches; Esc on an
          // empty field closes it.
          onEscapeKeyDown={(e) => {
            const field = searchRef.current?.querySelector('input');
            if (field?.value) e.preventDefault();
          }}
        >
          <DestinationPicker
            artifactId={search.artifactId}
            bots={search.bots}
            current={search.current}
            onPick={done(search.onPick)}
            onPickBot={done(search.onPickBot)}
          />
        </PopoverContent>
      )}
    </Popover>
  );
}
