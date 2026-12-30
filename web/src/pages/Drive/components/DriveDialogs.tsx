import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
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
import { spaceRef } from '@/hooks/useDrive';
import { useSharedUnder } from '@/hooks/useDriveLinks';
import { isImeComposing } from '@/lib/ime';
import type { DriveEntry, DriveSpace } from '@/types/drive';
import { isWithin, parentOf } from '../drivePaths';
import { spaceName, spaceTitle, type SpaceInView } from '../driveSpaces';
import type { NameResult } from '../useDriveActions';
import { FolderPicker } from './FolderPicker';
import { SpacePicker } from './SpaceSwitcher';
// The page's ground, as ConfirmDialog's `surface="page"` draws it.
import '@/components/ui/confirm-dialog.css';

export const DIALOG_SURFACE = 'sm:max-w-md border dash-form';

/** What the name dialog is asked for: a new folder in `dir`, or a new name for `entry`. */
export type NameAsk = { kind: 'folder'; dir: string } | { kind: 'rename'; entry: DriveEntry };

const NAME_COPY: Record<NameAsk['kind'], { title: string; body: string; placeholder: string | null; submit: string }> = {
  rename: { title: 'drive:actions.rename', body: 'drive:rename.description', placeholder: null, submit: 'drive:actions.rename' },
  folder: { title: 'drive:actions.newFolder', body: 'drive:newFolder.description', placeholder: 'drive:newFolder.placeholder', submit: 'drive:newFolder.submit' },
};

/** The server counts a name in bytes, and no letter takes less than one: past this it is too long whatever it is written in. */
const MAX_NAME_LETTERS = 255;

/**
 * What the server is not asked about, by the copy that says why: joined to its
 * folder, `.` or `..` would name that folder or the one above, and a pasted
 * page of text is refused there with no reason given.
 */
function brokenName(name: string): string | null {
  if (name === '.' || name === '..') return 'drive:errors.name.dot';
  return name.normalize('NFC').length > MAX_NAME_LETTERS ? 'drive:errors.name.tooLong' : null;
}

/**
 * A name, for a new folder or a rename. On a rename the name's stem is
 * selected, so typing replaces it and keeps the extension.
 */
export function NameDialog({ ask, onClose, onSubmit }: {
  ask: NameAsk | null;
  onClose: () => void;
  /** A refusal with a `field` is shown under the field; any other has had its toast. */
  onSubmit: (name: string) => Promise<NameResult>;
}) {
  const { t } = useTranslation();
  // Keyed by the caller per ask, so the draft starts from the ask it is for.
  const [draft, setDraft] = useState(ask?.kind === 'rename' ? ask.entry.name : '');
  const [busy, setBusy] = useState(false);
  // The refusal of the last name sent, until the name changes.
  const [refused, setRefused] = useState<{ name: string; message: string } | null>(null);
  const trimmed = draft.trim();
  const unchanged = ask?.kind === 'rename' && trimmed === ask.entry.name;
  const valid = !!trimmed && !trimmed.includes('/');
  const submit = async () => {
    if (!valid || busy) return;
    if (unchanged) {
      onClose();
      return;
    }
    const broken = brokenName(trimmed);
    if (broken) {
      setRefused({ name: trimmed, message: t(broken) });
      return;
    }
    setBusy(true);
    const result = await onSubmit(trimmed);
    setBusy(false);
    if (result.ok) onClose();
    else if (result.field) setRefused({ name: trimmed, message: result.field });
  };
  const fieldError = trimmed.includes('/')
    ? t('drive:errors.slash')
    : refused?.name === trimmed
      ? refused.message
      : null;
  const copy = ask ? NAME_COPY[ask.kind] : NAME_COPY.folder;
  const title = t(copy.title);
  const description = t(copy.body);
  return (
    <Dialog open={!!ask} onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>
        <Input
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          placeholder={copy.placeholder ? t(copy.placeholder) : undefined}
          aria-label={title}
          aria-invalid={!!fieldError || undefined}
          aria-describedby={fieldError ? 'drive-name-error' : undefined}
          autoFocus
          onFocus={(e) => {
            if (ask?.kind !== 'rename' || ask.entry.kind === 'folder') return;
            const dot = e.target.value.lastIndexOf('.');
            if (dot > 0) e.target.setSelectionRange(0, dot);
          }}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && !isImeComposing(e)) {
              e.preventDefault();
              void submit();
            }
          }}
        />
        {fieldError && (
          <p id="drive-name-error" role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{fieldError}</p>
        )}
        <DialogFooter>
          <Button variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
          <Button onClick={() => void submit()} disabled={!valid || busy || refused?.name === trimmed}>
            {busy ? t('common.saving') : t(copy.submit)}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

/** Where to move an entry, or put a copy of it. */
export interface PlaceAsk {
  mode: 'move' | 'copy';
  entry: DriveEntry;
}

const PLACE_COPY: Record<PlaceAsk['mode'], { title: string; body: string; submit: string; busy: string }> = {
  move: { title: 'drive:move.title', body: 'drive:move.description', submit: 'drive:move.submit', busy: 'drive:move.moving' },
  copy: { title: 'drive:copy.title', body: 'drive:copy.description', submit: 'drive:copy.submit', busy: 'drive:copy.copying' },
};

/** Who can open an entry in `to`, said before it goes there. */
function accessLine(t: TFunction, to: DriveSpace): string {
  if (to.kind === 'personal') return t('drive:place.personal');
  return t(to.kind === 'org' ? 'drive:place.org' : 'drive:place.team', { name: spaceName(t, to) });
}

interface PlaceDialogProps {
  /** The space the entry is in, and the spaces it may land in. */
  here: SpaceInView;
  ask: PlaceAsk | null;
  onClose: () => void;
  onSubmit: (mode: PlaceAsk['mode'], entry: DriveEntry, folder: string, to: DriveSpace) => Promise<NameResult>;
}

/**
 * Pick a space and a folder in it to move an entry into or put a copy in.
 * The space choice shows only with more than the person's own. In the
 * entry's own space a folder cannot go inside itself, so it and its own
 * folders are left out, and a move to where the entry already is is none;
 * a copy there lands beside it.
 */
export function PlaceDialog(props: PlaceDialogProps) {
  // Nothing to place in until the spaces are read; an entry to ask about is listed only once they are.
  return props.here.space ? <PlaceIn {...props} own={props.here.space} /> : null;
}

function PlaceIn({ here, ask, own, onClose, onSubmit }: PlaceDialogProps & { own: DriveSpace }) {
  const { t } = useTranslation();
  const entry = ask?.entry ?? null;
  // The folder picked, with the space it is in: a space that leaves the list
  // (its reach lost while this was open) takes its folder with it, so the
  // path is never read in another space.
  const [pick, setPick] = useState<{ space: string; folder: string } | null>(null);
  const [busy, setBusy] = useState(false);
  // A copy out of a space nothing lands in (a knowledge base) starts in the person's own Drive.
  const start = here.allows.change ? own : here.spaces?.find((s) => s.kind === 'personal') ?? here.spaces?.[0] ?? own;
  const chosen = (pick ? here.spaces?.find((s) => s.id === pick.space) : undefined) ?? start;
  const inOwn = chosen.id === own.id;
  const current = entry ? parentOf(entry.path) : '';
  const picked = pick?.space === chosen.id ? pick.folder : null;
  const target = picked ?? (inOwn ? current : '');
  // The moved file is a new one there, so a link to this one stops.
  const shared = useSharedUnder(ask?.mode === 'move' && !inOwn ? spaceRef(own) : null, entry?.path ?? '');
  const unmoved = ask?.mode === 'move' && inOwn && target === current;
  const copy = PLACE_COPY[ask?.mode ?? 'move'];
  const submit = async () => {
    if (!ask || unmoved) return;
    setBusy(true);
    const done = await onSubmit(ask.mode, ask.entry, target, chosen);
    setBusy(false);
    if (done.ok) onClose();
  };
  return (
    <Dialog open={!!entry} onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{t(copy.title, { name: entry?.name ?? '' })}</DialogTitle>
          <DialogDescription>{t(copy.body)}</DialogDescription>
        </DialogHeader>
        {here.several && here.spaces && (
          <SpacePicker
            spaces={here.spaces}
            value={chosen}
            orgName={here.orgName}
            onPick={(to) => setPick({ space: to.id, folder: '' })}
          />
        )}
        <FolderPicker
          space={spaceRef(chosen)}
          rootName={spaceTitle(t, chosen, here.several)}
          enabled={!!entry}
          picked={target}
          onPick={(folder) => setPick({ space: chosen.id, folder })}
          here={inOwn ? current : null}
          hidden={inOwn ? (path) => entry?.kind === 'folder' && isWithin(path, entry.path) : undefined}
        />
        {!inOwn && (
          <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }} data-testid="drive-place-access">
            {accessLine(t, chosen)}
            {ask?.mode === 'move' && ` ${t('drive:place.toTrash', { from: spaceName(t, own) })}`}
            {ask?.mode === 'move' && shared !== 0 && ` ${shared === null ? t('drive:place.anyLinkStops') : t('drive:place.linkStops', { count: shared })}`}
          </p>
        )}
        <DialogFooter>
          <Button variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
          <Button onClick={() => void submit()} disabled={busy || unmoved}>
            {busy ? t(copy.busy) : t(copy.submit)}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
