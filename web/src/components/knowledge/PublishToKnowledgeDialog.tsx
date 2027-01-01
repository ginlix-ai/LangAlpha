import { useId, useState } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { driveErrorType } from '@/api/drive';
import { apiErrorObject } from '@/api/errors';
import { sourceOf } from '@/api/knowledge';
import { Field } from '@/components/mcp/McpPrimitives';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import { useKnowledgeBases, useKnowledgeLookup, usePublishedAs, usePublishToKnowledge } from '@/hooks/useKnowledge';
import { drivePathKey } from '@/pages/Drive/drivePaths';
import { EntryPicker, type PickedEntry } from '@/pages/Drive/components/EntryPicker';
import { spaceLabel, useDriveSpace } from '@/pages/Drive/driveSpaces';
import {
  KNOWLEDGE_NOTE_MAX,
  KNOWLEDGE_SUMMARY_MAX,
  KNOWLEDGE_TITLE_MAX,
  type KnowledgeEntry,
  type KnowledgePublishedIn,
  type KnowledgeTarget,
  type PublishBody,
} from '@/types/knowledge';
import { knowledgeHref, titleFromName } from './knowledgeLinks';
import { knowledgeRefusal } from './knowledgeRefusal';
// The page's ground, as ConfirmDialog's `surface="page"` draws it.
import '@/components/ui/confirm-dialog.css';

/** An entry of a knowledge base, to publish an update of from the source it was last published from. */
export interface EntryUpdate {
  space: string;
  entry: KnowledgeEntry;
}

export type PublishToKnowledgeProps = { onClose: () => void } & (
  /** A knowledge base's own Publish: what goes in it is picked from the Drive first. */
  | { into: string; target?: never; update?: never }
  /** A Drive item or a thread: a new entry, or an update of what it was published as. */
  | { target: KnowledgeTarget; update?: never; into?: never }
  | { update: EntryUpdate; target?: never; into?: never }
);

interface PublishFormProps {
  target?: KnowledgeTarget;
  update?: EntryUpdate;
  /** The knowledge base it publishes to until another is picked, for one opened from a base. */
  into?: string;
  /** Another step of the dialog is on screen; what was written here is kept. */
  hidden?: boolean;
  onClose: () => void;
  /** Goes back a step in place of Cancel. */
  onBack?: () => void;
}

/** The entries a target was published as in a base, that the person may change. */
function changeableIn(found: readonly KnowledgePublishedIn[] | undefined, base: string | undefined): KnowledgeEntry[] {
  return found?.find((k) => k.space_id === base)?.entries.filter((e) => e.may_change) ?? [];
}

/** What "Publish as" offers: what the target was published as, then the rest the person may change, each once. */
function choicesOf(matches: readonly KnowledgeEntry[], listed: readonly KnowledgeEntry[] | undefined): KnowledgeEntry[] {
  const seen = new Set(matches.map((e) => e.root_entry_id));
  return [...matches, ...(listed ?? []).filter((e) => e.may_change && !seen.has(e.root_entry_id))];
}

/** The entry a name refused as taken (`exists`, which names its path) belongs to, among those offered. */
function takenBy(err: unknown, choices: readonly KnowledgeEntry[]): KnowledgeEntry | undefined {
  const path = driveErrorType(err) === 'exists' ? apiErrorObject(err)?.path : null;
  if (typeof path !== 'string') return undefined;
  // The server's own name rules: NFC and full case folding.
  const key = drivePathKey(path);
  return choices.find((e) => drivePathKey(e.path) === key);
}

/**
 * The publish form. On a target: pick a base the person may publish to (the
 * one it was published to, to begin with), then a new entry or an update of
 * one they may change there (what it was published as, to begin with). On
 * an entry: an update of it, read from the source it was last published
 * from. Then its title, summary and, for an update, what changed. Readers
 * get a copy as it is now; a later change reaches them only by publishing
 * again. The dialog holds it, and a share panel inline, where a dialog over
 * its popover would close the popover and itself with it.
 */
export function PublishForm({ target, update, into, hidden, onClose, onBack }: PublishFormProps) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const ids = useId();
  const spaces = useKnowledgeBases();
  const open = (spaces.bases ?? []).filter((s) => s.can_publish || s.id === update?.space);
  const publishedAs = usePublishedAs(target ?? null);
  const found = publishedAs.data;
  const [picked, setPicked] = useState<string | null>(null);
  // A base it was published to that takes a publish, to begin with; else the first that does.
  const startBase = update?.space ?? into ?? open.find((s) => changeableIn(found, s.id).length > 0)?.id;
  // The base it starts on is kept once known, so a refetch never moves the publish to another base
  // (and an update to a new entry there); a kept base that is no longer offered holds the publish.
  const [startedBase, setStartedBase] = useState<string | null>(null);
  const known = !!update || (spaces.isSuccess && !(target && publishedAs.isPending));
  const firstBase = startBase ?? open[0]?.id;
  if (!startedBase && known && firstBase) setStartedBase(firstBase);
  const want = picked ?? startedBase ?? into ?? null;
  const base = want ? open.find((s) => s.id === want) : open.find((s) => s.id === startBase) ?? open[0];
  const baseGone = !!want && spaces.isSuccess && !base;
  const matches = changeableIn(found, base?.id);
  const lookup = useKnowledgeLookup(target ? base?.id ?? null : null);
  const choices = update ? [update.entry] : choicesOf(matches, lookup.data?.entries);
  // What the person picked in this base; until then the entry it was published as there.
  const [as, setAs] = useState<{ base: string; entry: KnowledgeEntry | null } | null>(null);
  const pickedHere = as && as.base === base?.id ? as : null;
  // The entry it was published as in each base, as first read: a refetch that no longer finds it
  // leaves it the start, as one the person picked stays picked.
  const startNow = update?.entry ?? matches[0] ?? null;
  const [started, setStarted] = useState<Record<string, KnowledgeEntry>>({});
  if (base && startNow && !started[base.id]) setStarted({ ...started, [base.id]: startNow });
  const chosen = pickedHere ? pickedHere.entry : (base && started[base.id]) || startNow;
  // An entry no longer listed is still what is sent, so the server says it is gone rather than a
  // second entry being made.
  const updating = choices.find((e) => e.root_entry_id === chosen?.root_entry_id) ?? chosen ?? undefined;
  const unlisted = updating && !choices.some((e) => e.root_entry_id === updating.root_entry_id) ? updating : null;
  const matched = (e: KnowledgeEntry) => matches.some((m) => m.root_entry_id === e.root_entry_id);
  const asOption = (e: KnowledgeEntry) => (
    <option key={e.root_entry_id} value={e.root_entry_id}>{t('knowledge:publish.asUpdate', { title: e.title })}</option>
  );
  // An update is never sent as a new entry for want of knowing what was published, nor when that read failed.
  const resolving = !!target && publishedAs.isPending;
  const unresolved = !!target && publishedAs.isError;

  // The fields start from what is published (an update) or the item's name (a new entry), until typed in.
  const [typed, setTyped] = useState<{ title?: string; summary?: string; note: string }>({ note: '' });
  // A file's name loses its extension; a thread with no name known is named by the server from its title.
  const name = target?.kind === 'drive' ? titleFromName(target.name, target.entryKind) : target?.name ?? '';
  // The server refuses a longer title, so a long name starts cut to what it takes.
  const named = Array.from(name).slice(0, KNOWLEDGE_TITLE_MAX).join('');
  const title = typed.title ?? updating?.title ?? named;
  const summary = typed.summary ?? updating?.summary ?? '';
  const titleOptional = target?.kind === 'thread';
  const [error, setError] = useState<string | null>(null);
  const publish = usePublishToKnowledge();

  const ready = !!base && !resolving && !unresolved && (titleOptional || !!title.trim());
  const submit = () => {
    if (!base || !ready || publish.isPending) return;
    setError(null);
    const body: PublishBody = {
      ...(target ? { source: sourceOf(target) } : {}),
      ...(title.trim() ? { title: title.trim() } : {}),
      summary: summary.trim(),
      ...(updating ? { entry: updating.root_entry_id, ...(typed.note.trim() ? { note: typed.note.trim() } : {}) } : {}),
    };
    const baseName = spaceLabel(t, base);
    publish.mutate({ space: base.id, body }, {
      onSuccess: ({ entry, created }) => {
        onClose();
        const href = knowledgeHref({ space: base.id, entry: entry.root_entry_id });
        toast({
          title: created
            ? t('knowledge:publish.published', { title: entry.title, base: baseName })
            : t('knowledge:publish.updated', { title: entry.title, seq: entry.seq }),
          action: (
            <ToastAction altText={t('knowledge:publish.open')} onClick={() => navigate(href)}>
              {t('knowledge:publish.open')}
            </ToastAction>
          ),
          duration: 8000,
        });
      },
      onError: (err) => {
        // A name taken by an entry offered under "Publish as" points there; else only a rename helps.
        const taken = updating ? undefined : takenBy(err, choices);
        setError(taken ? t('knowledge:publish.existsUpdate', { title: taken.title }) : knowledgeRefusal(err, t, !!updating));
      },
    });
  };

  const busy = publish.isPending;
  const noBase = spaces.isSuccess && open.length === 0;
  return (
    <div className="flex flex-col gap-3" hidden={hidden}>
      {noBase ? (
        <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>{t('knowledge:publish.noBase')}</p>
      ) : spaces.isError ? (
        <p className="text-sm" role="alert" style={{ color: 'var(--color-loss)' }}>{t('knowledge:loadFailed')}</p>
      ) : (
        <form
          className="flex flex-col gap-3"
          onSubmit={(e) => {
            e.preventDefault();
            submit();
          }}
        >
          <Field label={t('knowledge:publish.base')} htmlFor={`${ids}-base`}>
            <Select
              id={`${ids}-base`}
              value={base?.id ?? ''}
              disabled={(!base && !baseGone) || busy || !!update}
              onChange={(e) => {
                setPicked(e.target.value);
                setTyped({ note: typed.note });
                setError(null);
              }}
            >
              {baseGone && <option value="" disabled>{t('knowledge:publish.pickBase')}</option>}
              {open.map((s) => (
                <option key={s.id} value={s.id}>{spaceLabel(t, s)}</option>
              ))}
            </Select>
          </Field>
          {target && base && (choices.length > 0 || unlisted) && (
            <Field label={t('knowledge:publish.as')} htmlFor={`${ids}-as`}>
              <Select
                id={`${ids}-as`}
                value={updating?.root_entry_id ?? ''}
                disabled={busy}
                onChange={(e) => {
                  const id = e.target.value;
                  setAs({ base: base.id, entry: [...choices, ...(unlisted ? [unlisted] : [])].find((c) => c.root_entry_id === id) ?? null });
                  setError(null);
                  setTyped({ note: typed.note });
                }}
              >
                <option value="">{t('knowledge:publish.asNew')}</option>
                {/* What it was published as comes first, set apart from the other entries the person may update. */}
                {matches.length > 0 && !update ? (
                  <>
                    <optgroup label={t('knowledge:publish.asPublished')}>{choices.filter((e) => matched(e)).map(asOption)}</optgroup>
                    {choices.some((e) => !matched(e)) && (
                      <optgroup label={t('knowledge:publish.asOthers')}>{choices.filter((e) => !matched(e)).map(asOption)}</optgroup>
                    )}
                  </>
                ) : choices.map(asOption)}
                {unlisted && asOption(unlisted)}
              </Select>
            </Field>
          )}
          {target && lookup.isError && (
            <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>{t('knowledge:publish.othersFailed')}</p>
          )}
          {baseGone && (
            <p role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>
              {t(update ? 'knowledge:publish.baseGone' : 'knowledge:publish.baseGonePick')}
            </p>
          )}
          {unresolved && (
            <p role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{t('knowledge:publish.publishedAsFailed')}</p>
          )}
          <Field label={t('knowledge:publish.titleLabel')} htmlFor={`${ids}-title`}>
            <Input
              id={`${ids}-title`}
              value={title}
              maxLength={KNOWLEDGE_TITLE_MAX}
              disabled={busy}
              placeholder={titleOptional ? t('knowledge:publish.titleFromThread') : undefined}
              onChange={(e) => setTyped({ ...typed, title: e.target.value })}
            />
          </Field>
          <Field label={t('knowledge:publish.summary')} hint={t('knowledge:publish.summaryHint')} htmlFor={`${ids}-summary`}>
            <Textarea
              id={`${ids}-summary`}
              value={summary}
              rows={3}
              maxLength={KNOWLEDGE_SUMMARY_MAX}
              disabled={busy}
              className="min-h-0 resize-none"
              onChange={(e) => setTyped({ ...typed, summary: e.target.value })}
            />
          </Field>
          {updating && (
            <Field label={t('knowledge:publish.note')} hint={t('knowledge:publish.noteHint')} htmlFor={`${ids}-note`}>
              <Input
                id={`${ids}-note`}
                value={typed.note}
                maxLength={KNOWLEDGE_NOTE_MAX}
                disabled={busy}
                onChange={(e) => setTyped({ ...typed, note: e.target.value })}
              />
            </Field>
          )}
          {/* Enter in a field submits; the footer's button does the same. */}
          <button type="submit" hidden aria-hidden="true" tabIndex={-1} />
        </form>
      )}
      <DialogFooter message={error}>
        <Button variant="ghost" onClick={onBack ?? onClose} disabled={busy}>{onBack ? t('common.back') : t('common.cancel')}</Button>
        {!noBase && (
          <Button onClick={submit} disabled={!ready || busy}>
            {busy ? t('knowledge:publish.publishing') : updating ? t('knowledge:publish.submitUpdate') : t('knowledge:publish.submit')}
          </Button>
        )}
      </DialogFooter>
    </div>
  );
}

/** The first step of a knowledge base's own Publish: the file or folder to publish. */
function ChooseSource({ hidden, picked, onPick, onNext, onClose }: {
  hidden: boolean;
  picked: PickedEntry | null;
  onPick: (picked: PickedEntry | null) => void;
  onNext: () => void;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const { here } = useDriveSpace(null);
  return (
    <div className="flex flex-col gap-4" hidden={hidden}>
      <EntryPicker here={here} picked={picked} onPick={onPick} />
      <DialogFooter>
        <Button variant="ghost" onClick={onClose}>{t('common.cancel')}</Button>
        <Button onClick={onNext} disabled={!picked}>{t('knowledge:publish.next')}</Button>
      </DialogFooter>
    </div>
  );
}

/** The publish form in a dialog, from the Drive's menus, a knowledge base entry, and a base's own Publish. */
export default function PublishToKnowledgeDialog({ target, update, into, onClose }: PublishToKnowledgeProps) {
  const { t } = useTranslation();
  const [picked, setPicked] = useState<PickedEntry | null>(null);
  const [step, setStep] = useState<'choose' | 'publish'>(into ? 'choose' : 'publish');
  const choosing = step === 'choose';
  // The file its form was opened for: both steps stay mounted from there, so
  // Back and on again finds what was written.
  const [formFor, setFormFor] = useState<string | null>(null);
  const from: KnowledgeTarget | undefined = target ?? (picked
    ? { kind: 'drive', space: picked.space, path: picked.entry.path, entryId: picked.entry.id, name: picked.entry.name, entryKind: picked.entry.kind }
    : undefined);
  const name = update ? update.entry.title : from?.name;
  return (
    <Dialog open onOpenChange={(next) => { if (!next) onClose(); }}>
      <DialogContent className="sm:max-w-md border dash-form" data-testid="knowledge-publish-dialog">
        <DialogHeader>
          <DialogTitle className="wrap-anywhere">
            {choosing ? t('knowledge:publish.chooseTitle') : name ? t('knowledge:publish.title', { name }) : t('knowledge:publish.titleThread')}
          </DialogTitle>
          <DialogDescription>{t('knowledge:publish.description')}</DialogDescription>
        </DialogHeader>
        {into && (
          <ChooseSource
            hidden={!choosing}
            picked={picked}
            onPick={setPicked}
            onNext={() => { setFormFor(picked?.entry.id ?? null); setStep('publish'); }}
            onClose={onClose}
          />
        )}
        {(!into || (picked && picked.entry.id === formFor)) && (
          <PublishForm
            key={from?.kind === 'drive' ? from.entryId : undefined}
            hidden={choosing}
            target={from}
            update={update}
            into={into}
            onClose={onClose}
            onBack={into ? () => setStep('choose') : undefined}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}
