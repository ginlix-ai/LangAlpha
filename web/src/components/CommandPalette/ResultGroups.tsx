import { useTranslation } from 'react-i18next';
import { ChevronRight, Pin } from 'lucide-react';
import { cn } from '@/lib/utils';
import { PACK_KINDS, usePackReadings } from './packKinds';
import { PaletteRow } from './PaletteRow';
import type { Lens, PaletteGroup, PaletteItem } from './types';

interface ResultGroupsProps {
  groups: PaletteGroup[];
  /** Every row in order, which the selection indexes. */
  flat: PaletteItem[];
  index: number;
  optionId: (index: number) => string;
  /** Opens a group alone from its header. */
  onOpen: (lens: Lens) => void;
  onHover: (item: PaletteItem) => void;
  onPick: (item: PaletteItem) => void;
  onMore: (item: PaletteItem) => void;
}

const MARKS = new Map(PACK_KINDS.map(({ kind, entry }) => [kind, entry.Mark]));
const READERS = new Map(PACK_KINDS.map(({ kind }, i) => [kind, i]));

/**
 * The results, in their groups: each row of a pack's kind with the mark and
 * reading its kind draws (a ticker's logo, its price and change), and each
 * pinned thread with its pin.
 */
export function ResultGroups({ groups, flat, index, optionId, onOpen, onHover, onPick, onMore }: ResultGroupsProps) {
  const { t } = useTranslation();
  const readings = usePackReadings(flat);

  return groups.map((group) => {
    const open = group.open;
    return (
      <div key={group.id} role="group" aria-label={group.label}>
        {/* For a pointer, the header opens its group alone; the keyboard has
            the group's Show all row. */}
        <div
          className={cn('command-palette-group', open && 'is-drillable')}
          aria-hidden
          onMouseDown={(e) => e.preventDefault()}
          onClick={open ? () => onOpen(open) : undefined}
        >
          {group.label}
          {open && <ChevronRight aria-hidden />}
        </div>
        {group.items.map((item) => {
          const i = flat.indexOf(item);
          const kind = item.of?.kind;
          const Mark = kind === undefined ? undefined : MARKS.get(kind);
          const readerAt = kind === undefined ? undefined : READERS.get(kind);
          const reading = readerAt === undefined ? null : readings[readerAt](item);
          return (
            <PaletteRow
              key={item.id}
              id={optionId(i)}
              index={i}
              active={i === index}
              icon={item.icon}
              accent={item.accent}
              mark={Mark ? <Mark item={item} className="command-palette-row-icon" /> : undefined}
              lead={item.lead}
              title={item.title || (reading?.title ?? '')}
              spans={item.spans}
              meta={item.meta}
              detail={item.detail}
              trailing={
                reading ? (
                  reading.trailing
                ) : (
                  item.pinned && (
                    // The sidebar's resting pinned marker.
                    <span className="command-palette-trailing command-palette-pin" role="img" aria-label={t('commandPalette:palette.pinned')}>
                      <Pin aria-hidden fill="currentColor" />
                    </span>
                  )
                )
              }
              moreLabel={t('commandPalette:palette.do.actions')}
              onMore={item.actions.length > 1 ? () => onMore(item) : undefined}
              onHover={() => onHover(item)}
              onPick={() => onPick(item)}
            />
          );
        })}
      </div>
    );
  });
}
