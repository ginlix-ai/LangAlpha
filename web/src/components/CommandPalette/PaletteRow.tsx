import type { ReactNode } from 'react';
import { Ellipsis } from 'lucide-react';
import { cn } from '@/lib/utils';
import type { PaletteItem } from './types';

interface RowProps {
  id: string;
  index: number;
  active: boolean;
  icon: PaletteItem['icon'];
  accent?: boolean;
  /** Drawn in the icon's column in place of the icon: a pack's mark for a row of its kind. */
  mark?: ReactNode;
  lead?: string;
  title: string;
  spans?: [number, number][];
  meta?: string;
  detail?: PaletteItem['detail'];
  /** Drawn at the row's end, in a box of its own that takes `.command-palette-trailing`. */
  trailing?: ReactNode;
  /** Opens the row's other actions, for a pointer: the keyboard has →. Unset for a row with none. */
  onMore?: () => void;
  moreLabel?: string;
  onHover: () => void;
  onPick: () => void;
}

export function PaletteRow({
  id,
  index,
  active,
  icon: Icon,
  accent,
  mark,
  lead,
  title,
  spans,
  meta,
  detail,
  trailing,
  onMore,
  moreLabel,
  onHover,
  onPick,
}: RowProps) {
  return (
    <div
      id={id}
      data-row={index}
      role="option"
      aria-selected={active}
      className={cn('command-palette-row', active && 'is-active', detail && 'has-detail')}
      // Moving, not entering: rows arriving under a still pointer take nothing.
      onMouseMove={active ? undefined : onHover}
      onMouseDown={(e) => e.preventDefault()}
      onClick={onPick}
    >
      {mark ?? <Icon className={cn('command-palette-row-icon', accent && 'is-accent')} aria-hidden />}
      <span className="command-palette-row-body">
        <span className="command-palette-row-line">
          {lead && <span className="command-palette-symbol">{lead}</span>}
          {title && (
            <span className="command-palette-title">
              <Highlighted text={title} spans={spans} />
            </span>
          )}
          {meta && <span className="command-palette-meta">{meta}</span>}
        </span>
        {detail && (
          <span className="command-palette-detail">
            <span className="command-palette-detail-label">{detail.label}</span>
            <Highlighted text={detail.text} spans={detail.spans} />
          </span>
        )}
      </span>
      {/* No ↵ on the selected row: the footer names what Enter does, and a
          key drawn here would push the row's quote aside as the keys move. */}
      {trailing}
      {onMore && (
        // For a pointer only, and hidden from the accessibility tree: the
        // keyboard opens the same actions with →, which the field's
        // description names. It never takes focus, so typing goes on.
        <button
          type="button"
          tabIndex={-1}
          aria-hidden
          title={moreLabel}
          className="command-palette-more tap-target"
          onMouseDown={(e) => e.preventDefault()}
          onClick={(e) => {
            e.stopPropagation();
            onMore();
          }}
        >
          <Ellipsis aria-hidden />
        </button>
      )}
    </div>
  );
}

/** `text` with the spans bolded; spans outside it, or overlapping, are clamped rather than trusted. */
export function Highlighted({ text, spans }: { text: string; spans?: [number, number][] }) {
  if (!spans?.length) return <>{text}</>;
  const parts: ReactNode[] = [];
  let at = 0;
  spans.forEach(([from, to], i) => {
    const start = Math.max(from, at);
    const end = Math.min(to, text.length);
    if (end <= start) return;
    if (start > at) parts.push(text.slice(at, start));
    parts.push(<mark key={i}>{text.slice(start, end)}</mark>);
    at = end;
  });
  if (at < text.length) parts.push(text.slice(at));
  return <>{parts}</>;
}
