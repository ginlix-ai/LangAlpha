import type { TFunction } from 'i18next';
import { Send } from 'lucide-react';
import { Trans, useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import type { Artifact } from '@/types/api';
import { useThreadMessage } from '../contexts/ThreadMessageContext';
import type { PublishIssue } from './filePanel/usePublish';

type Repair = Extract<PublishIssue, { kind: 'root' | 'cap' }>;

function warningText(t: TFunction, issue: PublishIssue, locale: string, inDrive: boolean) {
  switch (issue.kind) {
    case 'root': return (
      <Trans
        i18nKey="publish:rootRefs"
        components={{ path: <code className="whitespace-pre-wrap [overflow-wrap:anywhere]">{issue.example}</code> }}
      />
    );
    case 'cap': return issue.cap.code === 'too_many_bytes'
      ? t('publish:tooManyBytes', { size: formatBytes(issue.cap.limit, locale) })
      : t('publish:tooManyFiles', { limit: issue.cap.limit });
    case 'missing': return t(inDrive ? 'publish:drive.missing' : 'publish:missing');
    case 'unavailable': return t('publish:unavailable');
    case 'needsComputer': return t('publish:needsComputer');
  }
}

function repairRequest(t: TFunction, issue: Repair, file: string, updateNotice: string) {
  const task = issue.kind === 'root' ? t('publish:fixPaths')
    : issue.cap.code === 'too_many_bytes' ? t('publish:fixBytes', { limit: issue.cap.limit })
    : t('publish:fixFiles', { limit: issue.cap.limit });
  // The page controls the example. Leave free text, URL parameters and
  // encoded data out of the user message. The file is enough to investigate.
  const data = issue.kind === 'root' && /^\/[a-zA-Z0-9_./~@+-]{1,200}$/.test(issue.example)
    ? { file, example: issue.example } : { file };
  return [
    task,
    updateNotice,
    t('publish:fixScope'),
    JSON.stringify(data),
  ].filter(Boolean).join('\n');
}

export function PublishWarning({ issue, artifact, otherLink, canLeaveOut, canAsk, disabled, onClose }: {
  issue: PublishIssue;
  artifact: Artifact;
  otherLink: boolean;
  canLeaveOut: boolean;
  canAsk: boolean;
  disabled: boolean;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const send = useThreadMessage(canAsk ? artifact.workspace_id ?? undefined : undefined);
  const updateNotice = [
    artifact.shared && artifact.keep_updated && t('publish:fixAutomatic'),
    otherLink && t('publish:fixOtherLink'),
  ].filter(Boolean).join(' ');
  const repair = issue.kind === 'root' || (issue.kind === 'cap' && issue.cap.limit > 0) ? issue : null;
  return (
    <div className="flex flex-col items-start gap-2 rounded-lg border border-(--color-border-muted) bg-(--color-warning-soft) px-3 py-2.5 sm:flex-row sm:items-center sm:gap-3">
      <p className="min-w-0 flex-1 text-xs text-(--color-warning)" role="status">
        {warningText(t, issue, locale, artifact.kind === 'drive_link')}
        {issue.kind === 'cap' && canLeaveOut && ` ${t('publish:overCapLeaveOut')}`}
        {repair && send && updateNotice && ` ${updateNotice}`}
      </p>
      {repair && send && (
        <Button
          variant="outline"
          size="sm"
          className="tap-target h-8 shrink-0 gap-1.5 px-2.5 text-xs text-(--color-text-primary)"
          disabled={disabled}
          onClick={() => {
            const message = repairRequest(t, repair, artifact.path, updateNotice);
            onClose();
            send(message);
          }}
        >
          <Send className="h-3.5 w-3.5" />
          {t('publish:askForFix')}
        </Button>
      )}
    </div>
  );
}
