import filePanelParts from 'virtual:packs/filePanel';
import { KeyOwners, type Placed } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { offeredSlot, type OfferedPacks } from '@/packs/offered';
import type { PackLauncher } from '@/packs/slots/filePanel';
// The kinds' table, which a launcher's kind is checked against, loads and checks first.
import '@/lib/packTabs';

/**
 * The live views the file panel offers: the browser's own place, and the
 * launchers packs add. The kinds of tab themselves, with their bodies, are in
 * `@/lib/packTabs`, since a page draws them too.
 */

/** The launchers the panel offers itself, every one keyed, and the live views among them in order. */
const BASE_LAUNCHERS = ['files', 'memory', 'memo', 'drive', 'status', 'browser'] as const;
const BASE_LIVE_VIEWS = ['browser'] as const;

/** A live view in the order the panel offers them: the browser's own place, or a pack's launcher. */
export type LiveView = { base: (typeof BASE_LIVE_VIEWS)[number] } | { pack: PackLauncher };

function placedLaunchers(): Placed<LiveView>[] {
  const owners = new KeyOwners('file panel launchers');
  for (const key of BASE_LAUNCHERS) if (!(BASE_LIVE_VIEWS as readonly string[]).includes(key)) owners.claim(key, BASE_OWNER);
  return filePanelParts.flatMap(({ pack, part }) => (part.launchers ?? []).map((launcher) => {
    owners.claim(launcher.key, pack);
    if (!Object.hasOwn(part.tabs, launcher.kind)) {
      throw new PackClash(`file panel launchers: ${pack}'s "${launcher.key}" opens "${launcher.kind}", which no kind of its own names`);
    }
    return { pack, place: launcher.place, entry: { pack: launcher } as LiveView };
  }));
}

/** The live views offered with these packs: a pack's launcher only while the server runs it. */
export const liveViewsFor: (offered?: OfferedPacks) => readonly LiveView[] = offeredSlot<LiveView>(
  'file panel launchers',
  BASE_LIVE_VIEWS.map((key) => ({ base: key })),
  placedLaunchers(),
  (view) => ('base' in view ? view.base : view.pack.key),
);
