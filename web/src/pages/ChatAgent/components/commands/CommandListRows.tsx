import { useTranslation } from 'react-i18next';
import { useNow } from '@/hooks/useNow';
import { CommandProgress } from '@/components/jobProgress/JobProgressSlots';
import { cn } from '@/lib/utils';
import type { CommandRun } from '@/types/commands';
import { COMMAND_TICK_MS } from '../../hooks/useCommands';
import { RowClose, TRAY_ROW } from '../chatView/statusRows';
import { RunGlyph } from '../messageList/runCard';
import { CommandStopButton } from './CommandState';
import { commandName, commandRunningFor } from './commandWords';

/**
 * The tray's list of the commands the agent left running in the background:
 * what each does, how long it has run, and a Stop. A row opens the tool card
 * its command started from, and its live progress, if it writes any, sits
 * under it. The agent hears of each one when it ends, which the list says,
 * so nobody has to watch it.
 */
export function CommandListRows({ rows, limit, onOpen }: {
  rows: readonly CommandRun[];
  /** Draw only this many, the list being folded; the line under them still
   *  speaks of every command. */
  limit?: number;
  onOpen: (toolCallId: string) => void;
}) {
  const { t } = useTranslation();
  const now = useNow(COMMAND_TICK_MS);
  return (
    <>
      {rows.slice(0, limit).map((row) => {
        const name = commandName(row.description, row.tool, t);
        const toolCallId = row.tool_call_id;
        const body = (
          <>
            <span className="flex w-3.5 shrink-0 justify-center">
              <RunGlyph kind="live" />
            </span>
            <span className="min-w-0 flex-1 truncate text-[0.8125rem]" style={{ color: 'var(--color-text-primary)' }} title={name}>
              {name}
            </span>
            <span className="shrink-0 font-mono text-[0.71875rem] tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>
              {commandRunningFor(row, now, t)}
            </span>
          </>
        );
        return (
          <li key={row.command_id} className="min-w-0">
            <div className="flex min-w-0 items-center gap-1.5 pr-1.5">
              {toolCallId ? (
                <RowClose>
                  <button type="button" className={cn(TRAY_ROW, 'min-w-0 flex-1')} onClick={() => onOpen(toolCallId)}>
                    {body}
                  </button>
                </RowClose>
              ) : (
                <div className="flex min-w-0 flex-1 items-center gap-2 px-2 py-1.5">{body}</div>
              )}
              <CommandStopButton command={row} />
            </div>
            {/* Under the name, in from the glyph. */}
            <CommandProgress commandId={row.command_id} density="compact" className="pr-2 pb-1 pl-7.5" />
          </li>
        );
      })}
      <li className="px-2 pt-1 pb-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('chatView:chat.commands.pickedUp', { count: rows.length })}
      </li>
    </>
  );
}
