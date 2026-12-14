import { useId, type HTMLAttributes, type ReactNode } from 'react';
import { ChevronRight } from 'lucide-react';
import { cn } from '@/lib/utils';
import './botSurface.css';
import './BotAttachment.css';

/**
 * One row of a bot's attachment block (`BotAttachment.css`), which files and
 * hand-offs fill: a glyph in the lead column, the name over its meta line, the
 * row's own actions, and a chevron while the row opens something. The name's
 * button stretches over the row, so clicking anywhere but an action opens it.
 */
export function BotAttachmentRow({
  lead, leadClassName, name, nameId, title, label, describedBy, onOpen, meta, actions, children, ...row
}: Omit<HTMLAttributes<HTMLDivElement>, 'className' | 'title'> & {
  lead: ReactNode;
  leadClassName?: string;
  name: ReactNode;
  nameId?: string;
  /** The name's tooltip, on its button. */
  title: string;
  /** The button's accessible name, where the name alone does not say it. */
  label?: string;
  /** Read after the meta line as the button's description. */
  describedBy?: string;
  /** Opens what the row stands for; without it the name is not a button. */
  onOpen?: () => void;
  /** The line under the name; nothing for none. */
  meta?: ReactNode;
  actions?: ReactNode;
  /** After the chevron: what the row says to a screen reader alone. */
  children?: ReactNode;
}) {
  const metaId = useId();
  const nameSpan = <span id={nameId} className="bot-att-name block">{name}</span>;
  const description = [meta ? metaId : null, describedBy].filter(Boolean).join(' ') || undefined;
  return (
    <div {...row} className="bot-att-row" data-opens={onOpen ? '' : undefined}>
      <span className={cn('bot-att-lead', leadClassName)} aria-hidden>
        {lead}
      </span>
      <span className="bot-att-text">
        {onOpen ? (
          <button type="button" className="bot-att-hit" title={title} aria-label={label} aria-describedby={description} onClick={onOpen}>
            {nameSpan}
          </button>
        ) : nameSpan}
        {meta ? <span id={metaId} className="bot-att-meta">{meta}</span> : null}
      </span>
      {actions}
      {onOpen && <ChevronRight aria-hidden className="bot-att-chevron" />}
      {children}
    </div>
  );
}
