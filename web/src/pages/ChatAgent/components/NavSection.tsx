/**
 * A section of the nav's one list (Bots, Workspaces, Shared): a header that
 * folds it and stays in view while its rows scroll, and the fold its rows are
 * in. The two find each other by the section's name, since the Workspaces
 * header comes from the host and its rows from the tree.
 */
import { useRef, type ReactNode } from 'react';
import type { LucideIcon } from 'lucide-react';
import { cn } from '@/lib/utils';
import { FoldArrow } from '@/components/ui/fold-arrow';
import { setSectionFolded, useSectionFolded, type NavSectionName } from '../utils/navPrefs';
import { NeedsInputMark } from './navRowMarks';
import { headerPlace, NAV_SCROLLER, travelTo } from './navSectionScroll';
import '@/components/Sidebar/Sidebar.css';

interface NavSectionHeaderProps {
  section: NavSectionName;
  title: string;
  /** On the title's words, for the section's `aria-labelledby`. */
  titleId?: string;
  /** Also stays on the list's bottom edge while its section is below it. */
  foot?: boolean;
  /** Folded, says that a row it hides waits on the person. */
  showsWaiting?: boolean;
  /** The section's own buttons, at the header's end. */
  children?: ReactNode;
}

export function NavSectionHeader({ section, title, titleId, foot = false, showsWaiting = false, children }: NavSectionHeaderProps) {
  const folded = useSectionFolded(section);
  const headerRef = useRef<HTMLDivElement>(null);

  const toggle = () => {
    const header = headerRef.current;
    const scroller = header?.closest<HTMLElement>(NAV_SCROLLER);
    const place = header && scroller ? headerPlace(header, scroller) : null;
    if (header && scroller && place?.held === 'foot') {
      // Its rows are out of sight, folded or not: show them.
      setSectionFolded(section, false);
      travelTo(scroller, () => headerPlace(header, scroller).offset);
      return;
    }
    // Held over its scrolled rows, it would leave upwards with them.
    if (scroller && place?.held === 'top') scroller.scrollTop = place.offset;
    setSectionFolded(section, !folded);
  };

  return (
    <div ref={headerRef} className={cn('sidebar-section-header', foot && 'is-sticky-foot')}>
      <h2 className="sidebar-section-heading">
        <button type="button" className="sidebar-section-title tap-target" aria-expanded={!folded} onClick={toggle}>
          <span id={titleId} className="truncate">{title}</span>
          <FoldArrow open={!folded} className="size-3 sidebar-section-chevron" />
          {showsWaiting && <span className="sidebar-section-waiting"><NeedsInputMark /></span>}
        </button>
      </h2>
      {children && <div className="sidebar-section-actions">{children}</div>}
    </div>
  );
}

/** One of a header's own buttons. */
export function NavSectionAction({ icon: Icon, label, onClick }: { icon: LucideIcon; label: string; onClick: () => void }) {
  return (
    <button
      type="button"
      className="nav-panel-dismiss-btn sidebar-section-action-btn tap-target"
      onClick={onClick}
      aria-label={label}
      title={label}
    >
      <Icon className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
    </button>
  );
}

/**
 * A section's rows. Folded they stay mounted, out of sight and reach, so a
 * bot's row keeps how far its threads were paged, and the fold is CSS alone:
 * it follows rows that arrive while it moves, before the tree's kit has loaded.
 */
export function NavSectionFold({ section, children }: { section: NavSectionName; children: ReactNode }) {
  const folded = useSectionFolded(section);
  return (
    <div className={cn('nav-section-fold', folded && 'is-folded')} inert={folded || undefined}>
      <div>
        <div className="nav-section-rows">{children}</div>
      </div>
    </div>
  );
}
