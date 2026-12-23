import { Suspense, useState } from 'react';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { PublishToKnowledge } from '@/components/knowledge/LazyPublishToKnowledge';
import type { DriveEntry } from '@/types/drive';
import { NameDialog, PlaceDialog, type NameAsk, type PlaceAsk } from './components/DriveDialogs';
import { DriveShareDialog } from './components/LazyDriveShareDialog';
import { MemoMarkDialog, type MemoAsk } from './components/MemoMarkDialog';
import { DriveContext, type DriveContextValue } from './driveContext';
import { SaveSharedCopy } from './LazySaveSharedCopy';

/** One question at a time, with the space it was asked in: the same path in another space is another file. */
type Asked = { key: number; space: string | null } & (
  | { name: NameAsk }
  | { placing: PlaceAsk }
  | { memo: MemoAsk }
  | { publish: DriveEntry }
  | { saving: SharedFileRef }
  /** `open` is null while the dialog's code loads, and outlives the close, so its exit plays. */
  | { share: DriveEntry; open: boolean | null }
);

/**
 * What every part of the page reaches for: the space, the actions, the way
 * around the page, and the questions it asks (a name, a place to move or copy to),
 * whose dialogs live here.
 */
export function DriveProvider({ children, ...value }: Omit<DriveContextValue, 'ask'> & { children: React.ReactNode }) {
  const space = value.here.ref;
  const [asked, setAsked] = useState<Asked | null>(null);
  // Each ask is a new dialog, so one opened twice for a file starts empty.
  const [askKey, setAskKey] = useState(0);
  // With another space in view (Back, a link, a space lost) the question is
  // dropped: answered there, it would rename or move that space's file.
  if (asked && asked.space !== space) setAsked(null);
  const ask = (next: { name: NameAsk } | { placing: PlaceAsk } | { memo: MemoAsk } | { publish: DriveEntry } | { saving: SharedFileRef } | { share: DriveEntry; open: null }) => {
    setAskKey(askKey + 1);
    setAsked({ key: askKey + 1, space, ...next });
    return askKey + 1;
  };
  // A dialog closes the question it was opened for: one still sending when
  // its question was dropped must not close the next one as it lands.
  const close = () => setAsked((now) => (now?.key === askKey ? null : now));
  const nameAsk = asked && 'name' in asked ? asked.name : null;
  const placing = asked && 'placing' in asked ? asked.placing : null;
  const memoAsk = asked && 'memo' in asked ? asked.memo : null;
  const publishing = asked && 'publish' in asked ? asked.publish : null;
  const saving = asked && 'saving' in asked ? asked.saving : null;
  const sharing = asked && 'share' in asked && asked.open !== null ? { ...asked, open: asked.open } : null;
  const { actions } = value;
  const ctx: DriveContextValue = {
    ...value,
    ask: {
      rename: (entry) => ask({ name: { kind: 'rename', entry } }),
      move: (entry) => ask({ placing: { mode: 'move', entry } }),
      copy: (entry) => ask({ placing: { mode: 'copy', entry } }),
      newFolder: (dir) => ask({ name: { kind: 'folder', dir } }),
      memo: (entry, kind) => ask({ memo: { kind, entry } }),
      publish: (entry) => ask({ publish: entry }),
      saveShared: ({ code, name }) => ask({ saving: { code, name } }),
      share: (entry) => {
        // Code that will not load opens nothing; the stale-build notice says why, and the next press asks again.
        const key = ask({ share: entry, open: null });
        void DriveShareDialog.preload().then((loaded) =>
          // Not over a question asked while it loaded.
          setAsked((now) => (now?.key !== key || !('share' in now) ? now : loaded ? { ...now, open: true } : null)));
      },
    },
  };
  return (
    <DriveContext value={ctx}>
      {children}
      <NameDialog
        key={`name-${askKey}`}
        ask={nameAsk}
        onClose={close}
        onSubmit={async (name) => {
          if (nameAsk?.kind === 'rename') return actions.rename(nameAsk.entry, name);
          return actions.mkdir(nameAsk?.dir ?? '', name);
        }}
      />
      <MemoMarkDialog
        key={`memo-${askKey}`}
        ask={memoAsk}
        onClose={close}
        onSubmit={async (entry, change) => (await actions.setMemo(entry, change)) !== null}
      />
      {publishing && space && (
        <PublishToKnowledge
          key={`publish-${askKey}`}
          target={{ kind: 'drive', space, path: publishing.path, entryId: publishing.id, name: publishing.name, entryKind: publishing.kind }}
          onClose={close}
        />
      )}
      {saving && (
        <Suspense fallback={null}>
          <SaveSharedCopy key={`save-${askKey}`} {...saving} onClose={close} onOpen={value.openRoute} />
        </Suspense>
      )}
      {sharing && space && (
        <Suspense fallback={null}>
          <DriveShareDialog
            key={`share-${sharing.key}`}
            open={sharing.open}
            target={{ space, entryId: sharing.share.id, name: sharing.share.name, shared: value.here.shared }}
            onClose={() => setAsked((now) => (now?.key === sharing.key ? { ...sharing, open: false } : now))}
          />
        </Suspense>
      )}
      <PlaceDialog
        key={`place-${askKey}`}
        here={value.here}
        ask={placing}
        onClose={close}
        onSubmit={actions.place}
      />
    </DriveContext>
  );
}
