/**
 * The computer-status renderer. The vocabulary it draws (the status table and
 * the predicates over it) lives in `utils/computerStatus.ts`, which hooks and
 * other modules read without pulling in a component.
 */
import { useTranslation } from 'react-i18next';

import { Loader } from '@/components/ui/loader';

import {
  computerStatusUi,
  isComputerStatusTransitional,
  statusIsConnection,
  type StatusSubject,
} from '../utils/computerStatus';
import { useThisMac } from '../hooks/useRemoteControl';
import { MAC_TROUBLE_STATUS } from '../utils/macTrouble';

/**
 * How a computer's status reads, on every surface: this Mac's by its shell,
 * which knows what the server can't (a paused or stopped helper), and any
 * other's by the server's word.
 */
function useStatusUi({ enabled }: { enabled: boolean }) {
  const thisMac = useThisMac({ enabled });
  return (computer: StatusSubject | null | undefined) => {
    const trouble = computer && thisMac.of(computer)?.trouble;
    return trouble ? MAC_TROUBLE_STATUS[trouble] : computerStatusUi(computer);
  };
}

interface ComputerStatusIndicatorProps {
  /** The computer, not its status: its kind decides the words (Running or
   *  Connected) and its row whether it is on its first build. */
  computer: StatusSubject | null | undefined;
  /** Text after the label, such as the step a preparation is on. */
  detail?: string | null;
  /** Glyph size in px; the label follows the surrounding font size. */
  glyphSize?: number;
  /** Drop the words and keep the glyph, for a surface that names the state elsewhere. */
  glyphOnly?: boolean;
  /**
   * Another region on this surface already announces this machine's
   * connection (its connection line, or another indicator of the same
   * machine), so this one stays quiet for a machine whose status is its
   * connection. A hosted machine is unaffected.
   */
  connectionSpokenElsewhere?: boolean;
  className?: string;
}

/**
 * Glyph plus text, never a bar or a wash. The dot shapes carry no text of
 * their own, so the label is what a screen reader hears; a machine in flight
 * also gets `role="status"`, which announces the transition without stealing
 * focus. Only in flight: a gallery page of settled machines would otherwise be
 * eight live regions announcing nothing. A machine whose status is its
 * connection keeps the region while settled too, since it connects and
 * disconnects with nobody acting here.
 */
export function ComputerStatusIndicator({
  computer,
  detail = null,
  glyphSize = 11,
  glyphOnly = false,
  connectionSpokenElsewhere = false,
  className,
}: ComputerStatusIndicatorProps) {
  const { t } = useTranslation();
  const ui = useStatusUi({ enabled: computer?.kind === 'ssh' })(computer);
  const label = t(ui.labelKey, ui.fallback);
  const Icon = ui.icon;
  const announces = computer && statusIsConnection(computer)
    ? !connectionSpokenElsewhere
    : isComputerStatusTransitional(computer?.status);

  let glyph: React.ReactNode;
  if (ui.shape === 'live') {
    glyph = <Loader size={glyphSize} style={{ color: ui.color }} />;
  } else if (ui.shape === 'icon' && Icon) {
    const size = Math.max(glyphSize, ui.iconMin ?? 0);
    glyph = <Icon style={{ width: size, height: size, color: ui.color }} />;
  } else {
    glyph = (
      <span
        className="rounded-full shrink-0"
        style={{
          width: glyphSize * 0.6,
          height: glyphSize * 0.6,
          backgroundColor: ui.shape === 'dot' ? ui.color : 'transparent',
          border: ui.shape === 'hollow' ? `1px solid ${ui.color}` : undefined,
        }}
      />
    );
  }

  return (
    <span
      className={className ? `inline-flex items-center gap-1.5 ${className}` : 'inline-flex items-center gap-1.5'}
      role={announces ? 'status' : undefined}
      aria-live={announces ? 'polite' : undefined}
      title={glyphOnly ? label : undefined}
    >
      <span aria-hidden="true" className="inline-flex items-center shrink-0">
        {glyph}
      </span>
      {glyphOnly ? (
        <span className="sr-only">{detail ? `${label}, ${detail}` : label}</span>
      ) : (
        <span style={ui.tinted ? { color: ui.color } : undefined}>
          {label}
          {detail && (
            <>
              <span aria-hidden="true"> · </span>
              {detail}
            </>
          )}
        </span>
      )}
    </span>
  );
}

/**
 * One polite region per machine whose status is its connection, read as its
 * name and state, for a surface where every indicator of it keeps quiet: a
 * gallery of several machines repeats each on its cards and its menu rows.
 */
export function ConnectionAnnouncements({
  computers,
}: {
  computers: ReadonlyArray<StatusSubject & { computer_id: string; name: string }>;
}) {
  const { t } = useTranslation();
  const statusUi = useStatusUi({ enabled: true });
  return (
    <div className="sr-only" data-testid="connection-announcements">
      {computers.filter(statusIsConnection).map((computer) => {
        const ui = statusUi(computer);
        return (
          <span key={computer.computer_id} role="status" aria-live="polite">
            {`${computer.name}, ${t(ui.labelKey, ui.fallback)}`}
          </span>
        );
      })}
    </div>
  );
}
