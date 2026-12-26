import React, { memo, useState } from 'react';
import { SPRING_FOLD } from '@/lib/motion';
import { motion } from '@/lib/framer';
import { ChevronDown } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { getToolIcon, getCompletedRowTitle, getCompletedSummary, isFailedCall, isPlainFileToolPath } from '../toolDisplayConfig';
import { classifyAgentPath, ranElsewhere } from '../../utils/agentPaths';
import { driveDestination } from '../../utils/agentArtifactRouting';
import { isCallOut } from '../callState';
import { RunningLine } from './ToolCallRow';
import { RowIcon, FailedIconBadge, MoreInFlight } from './ActivityRowParts';
import { FoldPanel } from './FoldPanel';
import { SwapCell } from '@/components/ui/crossfade';
import { announceAnchoredToggle } from '../../utils/anchoredToggle';
import { EditDiff } from './EditDiff';
import { editStrings, filePathOf } from './groupFileToolRuns';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import type { ActivityItem, ToolActivityItem } from './activityTypes';

interface FileToolGroupRowProps {
  /** A single file call, or compatible settled calls of one verb. */
  items: ToolActivityItem[];
  onToolCallClick?: (item: ActivityItem) => void;
  onOpenFile?: (path: string, workspaceId?: string) => void;
  /** The run's last call is still out: the title shimmers until it lands. */
  isStreaming?: boolean;
}

// The panel reads this computer. A URL, a different machine, a Drive the
// viewer cannot open or a file not written yet leaves the original call as
// the destination.
function fileTab(call: ToolActivityItem, path: string, drive: boolean) {
  if (ranElsewhere(call.toolCall?.args)) return null;
  if (call.toolName === 'Write' && isCallOut(call)) return null;
  if (call.toolName === 'Read' && /^https?:\/\//i.test(path)) return null;
  const info = classifyAgentPath(path, call.root);
  if (driveDestination(info)) return drive ? 'drive' : null;
  return info.kind === 'memory' ? 'memory' : 'files';
}

/**
 * One row for a run of Read, Edit or Write calls: the verb with a count,
 * then a pill per distinct file. A run that keeps hitting one file (a report
 * edited eight times) names the file once and counts the calls beside it.
 * An Edit run keeps the single chevron, which opens every diff in order.
 */
export const FileToolGroupRow = memo(function FileToolGroupRow({ items, onOpenFile, onToolCallClick, isStreaming = false }: FileToolGroupRowProps): React.ReactElement {
  const { t } = useTranslation();
  const [expanded, setExpanded] = useState(false);
  const { root } = items[0];
  const toolName = items[0].toolName || 'Read';
  const IconComponent = getToolIcon(toolName, items[0].toolCall?.args, root);
  const isFailed = items.some(isFailedCall);
  const single = items.length === 1;
  const item = items[0];
  const failedLabel = t('toolArtifact:a11y.toolCallFailed');

  const { drive } = useLinkActions();
  const entries = items.map((call) => {
    const path = filePathOf(call) ?? '';
    const name = path.split('/').pop() || path;
    const tab = path && fileTab(call, path, drive);
    const action = tab && onOpenFile
      ? {
        onClick: () => onOpenFile(path),
        title: t('toolArtifact:a11y.openInTab', { tab: t(`filePanel:tabs.${tab}`) }),
      }
      : { onClick: () => onToolCallClick?.(call), title: t('toolArtifact:toolCall') };
    const label = single
      ? getCompletedSummary(toolName, call.toolCall, t, { root }) || (isPlainFileToolPath(toolName, path, root) && name)
      : name;
    const thumbnail = call.toolCallResult?.artifact?.read_thumbnail;
    return {
      call, path, name, label, action,
      thumbnail: toolName === 'Read' && path && typeof thumbnail === 'string' && !isFailedCall(call) ? thumbnail : null,
    };
  });

  // Name each path once, but retain every Read's snapshot and click target.
  const files = new Map<string, typeof entries[number]>();
  for (const entry of entries) {
    if (entry.path && !files.has(entry.path)) files.set(entry.path, entry);
  }
  const pills = [...files.values()].filter((entry) => entry.label);
  const previews = entries.filter((entry) => entry.thumbnail);
  const verbKey = toolName === 'Edit' ? 'edit' : toolName === 'Write' ? 'write' : 'read';
  const title = single ? getCompletedRowTitle(toolName, item.toolCall, t, { root }) : files.size > 1
    ? t(`toolArtifact:fileGroup.${verbKey}`, { count: files.size })
    : t(`toolArtifact:fileGroup.${verbKey}One`);
  const repeat = !single && files.size <= 1
    ? (toolName === 'Edit' ? t('toolArtifact:fileGroup.edits', { count: items.length }) : `${items.length}×`)
    : null;

  const diffs = toolName === 'Edit'
    ? entries.map(({ call, name }) => ({ id: call.id, name, ...editStrings(call) })).filter((d) => d.oldStr || d.newStr)
    : [];
  const hasDiff = diffs.length > 0;
  const singleAction = entries[0].action;
  // Only a lone call has a running line of its own; a run's title holds still
  // while its newest call is out.
  const runningSingle = isStreaming && single;

  return (
    <div className={`titem${isFailed ? ' failed' : ''}${isStreaming ? ' running' : ''}`} data-file-group={single ? undefined : toolName}>
      <div className="titem-icon" title={isFailed ? failedLabel : undefined}>
        <RowIcon running={isStreaming}><IconComponent className="h-4 w-4" /></RowIcon>
        <FailedIconBadge failed={isFailed} label={failedLabel} />
      </div>
      {/* No flex gap: the diffs' spacing rides inside their fold, so it opens
          and closes with them instead of landing whole on the first frame. */}
      <div className="titem-body" style={{ gap: 0 }}>
        <SwapCell swapKey={runningSingle ? 'running' : 'settled'} layerClassName="titem-line flex-wrap gap-y-[4px]">
          {runningSingle ? <><RunningLine item={item} onOpen={singleAction.onClick} /><MoreInFlight /></> : <>
            {pills.length > 0 ? <span className="titem-title">{title}</span>
                : <button type="button" {...singleAction} className="titem-title titem-title-button">{title}</button>}
            {pills.map(({ path, label, action }) => <span key={path} className="titem-pill-wrap">
              <button type="button" {...action} className="obj">{label}</button>
            </span>)}
            <MoreInFlight />
            {repeat && <span style={{ opacity: 0.55, fontSize: '0.8125rem' }}>{repeat}</span>}
            {hasDiff && !isStreaming && (
              <button
                type="button"
                onClick={(e) => { announceAnchoredToggle(e.currentTarget); setExpanded(!expanded); }}
                className="inline-flex items-center shrink-0 bg-transparent border-0 p-0 cursor-pointer"
                style={{ color: 'inherit', alignSelf: 'center' }}
                aria-expanded={expanded}
                aria-label={expanded ? t('toolArtifact:a11y.collapseDiff') : t('toolArtifact:a11y.expandDiff')}
              >
                <motion.span className="inline-flex" animate={{ rotate: expanded ? 90 : 0 }} transition={SPRING_FOLD}>
                  <ChevronDown className="h-3 w-3 -rotate-90" style={{ opacity: 0.5 }} />
                </motion.span>
              </button>
            )}
          </>}
        </SwapCell>

        {previews.length > 0 && (
          <div className="flex flex-wrap items-start gap-2 pt-2">
            {previews.map(({ call, name, thumbnail, action }) => (
              <button
                key={call.id}
                type="button"
                {...action}
                className="tap-target max-w-full cursor-pointer rounded-md border border-[var(--color-border-muted)] hover:border-[var(--color-text-tertiary)] transition-colors"
              >
                <img
                  src={`data:image/webp;base64,${thumbnail}`}
                  alt={name}
                  className="block max-h-24 max-w-32 rounded-[inherit]"
                />
              </button>
            ))}
          </div>
        )}

        <FoldPanel open={expanded && hasDiff && !isStreaming}>
          {/* The body's former 6px gap plus the 8px the diffs kept above them. */}
          <div className="pt-3.5 flex flex-col gap-2">
            {diffs.map((d, i) => (
              <div key={d.id || i}>
                {files.size > 1 && d.name && (
                  <div className="font-mono mb-1" style={{ fontSize: '0.6875rem', color: 'var(--Labels-Tertiary)' }}>
                    {d.name}
                  </div>
                )}
                <EditDiff oldStr={d.oldStr} newStr={d.newStr} />
              </div>
            ))}
          </div>
        </FoldPanel>
      </div>
    </div>
  );
});
