import React, { createElement, useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, File as FileIcon, MoreHorizontal } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { Disclosure } from '@/components/ui/Disclosure';
import { cn } from '@/lib/utils';
import { fileKindIcon } from '../../utils/filePaths';
import type { OpenFileHandler } from '../../utils/fileLocation';
import type { TurnFile } from '../../utils/turnFiles';
import type { TurnFileCardsProps } from '../messageList/TurnFileCards';
import { BotAttachmentRow } from './BotAttachmentRow';
import { describeFile, fileChange, useTurnFilesEntrance } from './turnFileFacts';
import { TurnFileMenuItems } from './TurnFileMenuItems';

/** Shown before "N more files": a block of three reads at a glance. */
const SHOWN_FILES = 3;

/**
 * A bot's files, as an attachment under the message they came with: a row per
 * file at the bubble's left edge, the first three shown and the rest one
 * "N more files" row away. The whole row opens the file, as the deck's card
 * does; the deck's other actions sit behind the row's overflow button.
 */
export function BotFileAttachment({ files, entering = false, onOpenFile, onDownloadFile, onReveal }: TurnFileCardsProps): React.ReactElement | null {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement>(null);
  const restId = useId();
  useTurnFilesEntrance(rootRef, entering);

  if (files.length === 0) return null;
  const shown = files.length > SHOWN_FILES + 1 ? files.slice(0, SHOWN_FILES) : files;
  const rest = files.slice(shown.length);
  const row = (file: TurnFile) => (
    <BotFileRow key={`${file.workspaceId ?? ''}/${file.path}`} file={file} onOpenFile={onOpenFile} onDownloadFile={onDownloadFile} />
  );

  return (
    <div ref={rootRef} className="bot-att bot-att-tuck" data-testid="turn-files" data-bot-attachment="">
      {shown.map(row)}
      {rest.length > 0 && (
        <>
          <Disclosure open={open} id={restId}>
            <div className="bot-att-rest">{rest.map(row)}</div>
          </Disclosure>
          <button
            type="button"
            className="bot-att-more"
            aria-expanded={open}
            aria-controls={restId}
            onClick={() => {
              setOpen((v) => !v);
              if (!open) onReveal?.();
            }}
          >
            <span>{open ? t('bots:deliverables.files.fewer') : t('bots:deliverables.files.more', { count: rest.length })}</span>
            <ChevronDown aria-hidden className={cn('bot-att-chevron transition-transform motion-reduce:transition-none', open && 'rotate-180')} />
          </button>
        </>
      )}
    </div>
  );
}

function BotFileRow({ file, onOpenFile, onDownloadFile }: {
  file: TurnFile;
  onOpenFile: OpenFileHandler;
  onDownloadFile?: (path: string, workspaceId?: string) => void;
}): React.ReactElement {
  const { t } = useTranslation();
  // Only an Edit says a file was there before and what changed; a Write may
  // have made it or replaced it, so a written file says neither.
  const change = fileChange(file);
  const { name, kind, meta } = describeFile(file, t, change && `${t('bots:deliverables.files.updated')} ${change}`);

  return (
    <BotAttachmentRow
      lead={createElement(kind ? fileKindIcon(kind) : FileIcon, { className: 'h-3.5 w-3.5' })}
      leadClassName="bot-att-icon"
      name={name}
      title={file.path}
      label={t('chatView:chat.turnFiles.openTitle', { path: file.path })}
      onOpen={() => onOpenFile(file.path, file.workspaceId, file.location)}
      meta={meta && <span className="bot-att-cut">{meta}</span>}
      actions={(
        <DropdownMenu modal={false}>
          <DropdownMenuTrigger asChild>
            <button type="button" className="bot-att-overflow tap-target" aria-label={t('bots:deliverables.files.actions', { name })}>
              <MoreHorizontal className="h-4 w-4" />
            </button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end" sideOffset={4}>
            <TurnFileMenuItems file={file} onOpenFile={onOpenFile} onDownloadFile={onDownloadFile} />
          </DropdownMenuContent>
        </DropdownMenu>
      )}
    />
  );
}
