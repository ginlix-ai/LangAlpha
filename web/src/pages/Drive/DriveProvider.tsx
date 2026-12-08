import { useState } from 'react';
import type { DriveEntry } from '@/types/drive';
import { MoveDialog, NameDialog, type NameAsk } from './components/DriveDialogs';
import { MemoMarkDialog, type MemoAsk } from './components/MemoMarkDialog';
import { DriveContext, type DriveContextValue } from './driveContext';

/** One question at a time, with the space it was asked in: the same path in another space is another file. */
type Asked = { key: number; space: string | null } & (
  | { name: NameAsk }
  | { moving: DriveEntry }
  | { memo: MemoAsk }
);

/**
 * What every part of the page reaches for: the space, the actions, the way
 * around the page, and the questions it asks (a name, a folder to move into),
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
  const ask = (next: { name: NameAsk } | { moving: DriveEntry } | { memo: MemoAsk }) => {
    setAskKey(askKey + 1);
    setAsked({ key: askKey + 1, space, ...next });
  };
  // A dialog closes the question it was opened for: one still sending when
  // its question was dropped must not close the next one as it lands.
  const close = () => setAsked((now) => (now?.key === askKey ? null : now));
  const nameAsk = asked && 'name' in asked ? asked.name : null;
  const moving = asked && 'moving' in asked ? asked.moving : null;
  const memoAsk = asked && 'memo' in asked ? asked.memo : null;
  const { actions } = value;
  const ctx: DriveContextValue = {
    ...value,
    ask: {
      rename: (entry) => ask({ name: { kind: 'rename', entry } }),
      move: (entry) => ask({ moving: entry }),
      newFolder: (dir) => ask({ name: { kind: 'folder', dir } }),
      memo: (entry, kind) => ask({ memo: { kind, entry } }),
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
      <MoveDialog
        key={moving?.id ?? 'none'}
        space={space}
        entry={moving}
        onClose={close}
        onMove={actions.moveInto}
      />
    </DriveContext>
  );
}
