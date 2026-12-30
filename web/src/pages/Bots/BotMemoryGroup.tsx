/**
 * What a bot has learned about its job, on its settings page: a row for each
 * thing it keeps, which unfolds to read it, change it or delete it, and a way
 * to clear it all. The bot writes these itself as it talks with people. The
 * files' paths and headers stay out of sight: a row is named as the bot named
 * the lesson. A draft outlives its row being folded, and its file being
 * deleted by the bot meanwhile.
 */
import { useId, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { Button } from '@/components/ui/button';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { Disclosure } from '@/components/ui/Disclosure';
import { useBotMemory, useChangeBotMemory } from '@/hooks/useBotMemory';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { BotMemoryFile } from '@/types/botMemory';
import { SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import { LIST_KEY, hasHeader, memoryBody, memoryLine, memoryTitle } from './botMemoryFiles';
import { BotMemoryText } from './BotMemoryText';
import { MemoryEditor } from './MemoryEditor';
import { RowError } from './rowParts';
import { useMemoryDraft, type MemoryRead } from './useMemoryDraft';
import './botMemory.css';

export function BotMemoryGroup({ botId, name, shared = false, editable = true }: {
  botId: string;
  name: string;
  /** A workspace's bot, which only its editors teach. */
  shared?: boolean;
  editable?: boolean;
}) {
  const { t } = useTranslation();
  const baseId = useId();
  const owner = { botId, shared };
  const memory = useBotMemory(owner);
  const { save, remove, clear } = useChangeBotMemory(owner);
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  // Each file as it was when its draft was begun: its row stays for the draft
  // when the file itself is gone.
  const [begun, setBegun] = useState<Readonly<Record<string, BotMemoryFile>>>({});
  const [confirmingClear, setConfirmingClear] = useState(false);
  const [clearFailed, setClearFailed] = useState(false);

  // A file left blank holds nothing to show.
  const files = (memory.data?.files ?? []).filter((file) => file.content.trim());
  const there = new Set(files.map((file) => file.key));
  const rows = [...files, ...Object.values(begun).filter((file) => !there.has(file.key))];
  const rowId = (key: string) => `${baseId}-${key}`;

  const toggle = (key: string) => setOpen((was) => {
    const next = new Set(was);
    if (!next.delete(key)) next.add(key);
    return next;
  });
  const openFile = (key: string) => {
    setOpen((was) => new Set(was).add(key));
    document.getElementById(rowId(key))?.focus();
  };
  const reread = async (key: string): Promise<MemoryRead | null> => {
    const { data, isError } = await memory.refetch();
    if (isError || !data) return null;
    const file = data.files.find((f) => f.key === key);
    return { text: file?.content ?? '', at: file?.modified_at ?? null };
  };

  let content: ReactNode;
  if (memory.isPending) {
    content = <Note>{t('bots:memory.loading')}</Note>;
  } else if (!memory.data) {
    content = (
      <Note>
        {t('bots:memory.loadFailed')}{' '}
        <button type="button" className="underline underline-offset-4" onClick={() => void memory.refetch()}>
          {t('common.retry')}
        </button>
      </Note>
    );
  } else {
    content = (
      <>
        {!files.length && <Note>{t(shared ? 'bots:memory.emptyShared' : 'bots:memory.empty', { name })}</Note>}
        {rows.map((file) => (
          <MemoryFileRow
            key={file.key}
            id={rowId(file.key)}
            file={file}
            there={there}
            name={name}
            editable={editable}
            open={open.has(file.key)}
            onToggle={() => toggle(file.key)}
            onOpenFile={openFile}
            onBegin={() => setBegun((was) => ({ ...was, [file.key]: file }))}
            save={(text, at) => save.mutateAsync({ key: file.key, content: text, modified_at: at })
              .then((now) => ({ text: now.content, at: now.modified_at }))}
            reread={() => reread(file.key)}
            onDelete={async () => {
              await remove.mutateAsync(file.key);
              setBegun(({ [file.key]: _, ...rest }) => rest);
            }}
          />
        ))}
        {memory.data.truncated && <Note>{t('bots:memory.truncated')}</Note>}
        {clearFailed && <SettingsCardBody><RowError message={t('bots:memory.clearFailed')} /></SettingsCardBody>}
      </>
    );
  }

  return (
    <SettingsGroup
      title={t('bots:memory.title')}
      description={t(shared ? 'bots:memory.descShared' : 'bots:memory.desc', { name })}
      action={editable && files.length > 0 && (
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={clear.isPending}
          onClick={() => { setClearFailed(false); setConfirmingClear(true); }}
        >
          {t('bots:memory.clear')}
        </Button>
      )}
    >
      {content}
      <ConfirmDialog
        open={confirmingClear}
        onOpenChange={setConfirmingClear}
        title={t('bots:memory.clearTitle', { name })}
        message={t(shared ? 'bots:memory.clearMessageShared' : 'bots:memory.clearMessage', { name })}
        confirmLabel={t('bots:memory.clear')}
        onConfirm={async () => {
          try {
            await clear.mutateAsync();
            setBegun({});
          } catch {
            setClearFailed(true);
          }
        }}
      />
    </SettingsGroup>
  );
}

function Note({ children }: { children: ReactNode }) {
  return (
    <SettingsCardBody>
      <p className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>{children}</p>
    </SettingsCardBody>
  );
}

function MemoryFileRow({ id, file, there, name, editable, open, onToggle, onOpenFile, onBegin, save, reread, onDelete }: {
  id: string;
  file: BotMemoryFile;
  /** The files there are, which a link in the text may open. */
  there: ReadonlySet<string>;
  name: string;
  editable: boolean;
  open: boolean;
  onToggle: () => void;
  onOpenFile: (key: string) => void;
  /** A draft is begun. */
  onBegin: () => void;
  save: (text: string, at: string | null) => Promise<MemoryRead>;
  reread: () => Promise<MemoryRead | null>;
  onDelete: () => Promise<void>;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const bodyId = useId();
  const [confirming, setConfirming] = useState(false);
  const [deleteFailed, setDeleteFailed] = useState(false);
  const state = useMemoryDraft({
    saved: { text: file.content, at: file.modified_at }, source: file.key, save, reread,
  });
  // Deleted by the bot, and no draft of it left.
  if (!there.has(file.key) && !state.held) return null;
  const title = memoryTitle(file, t);
  const line = state.dirty && !open ? t('bots:memory.unsaved') : memoryLine(file, t);
  return (
    <div className="bot-memory-item" data-testid="bot-memory-file">
      <button
        type="button"
        id={id}
        className="settings-machine"
        aria-expanded={open}
        aria-controls={bodyId}
        onClick={onToggle}
      >
        <span className="settings-machine-text">
          <span className="settings-machine-label line-clamp-2 wrap-anywhere">{title}</span>
          {line && <span className="settings-machine-desc line-clamp-2 wrap-anywhere">{line}</span>}
        </span>
        {file.modified_at && (
          <span className="settings-machine-desc shrink-0 whitespace-nowrap">{relativeTime(file.modified_at, locale, now)}</span>
        )}
        <ChevronRight aria-hidden="true" className={cn('settings-row-chevron transition-transform', open && 'rotate-90')} />
      </button>
      <Disclosure id={bodyId} open={open} className="bot-memory-open">
        {state.held ? (
          <div className="flex flex-col gap-2">
            <MemoryEditor
              closable
              readOnly={!editable}
              label={title}
              state={state}
              savedAt={file.modified_at}
              hint={hasHeader(file.content) ? t('bots:memory.headerHint') : undefined}
            />
          </div>
        ) : (
          <>
            <BotMemoryText from={file.key} text={memoryBody(file.content)} there={there} onOpenFile={onOpenFile} />
            {editable && (
              <div className="mt-3 flex flex-wrap justify-end gap-2">
                <Button type="button" variant="ghost" size="sm" onClick={() => { setDeleteFailed(false); setConfirming(true); }}>
                  {t('common.delete')}
                </Button>
                <Button type="button" variant="outline" size="sm" onClick={() => { onBegin(); state.begin(); }}>
                  {t('bots:memory.edit')}
                </Button>
              </div>
            )}
            {deleteFailed && <RowError message={t('bots:memory.deleteFailed')} />}
          </>
        )}
      </Disclosure>
      <ConfirmDialog
        open={confirming}
        onOpenChange={setConfirming}
        title={t('bots:memory.deleteTitle', { title })}
        message={t(file.key === LIST_KEY ? 'bots:memory.deleteListMessage' : 'bots:memory.deleteMessage', { name })}
        onConfirm={async () => {
          try {
            await onDelete();
          } catch {
            setDeleteFailed(true);
          }
        }}
      />
    </div>
  );
}
