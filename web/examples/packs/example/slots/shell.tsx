import { BookMarked } from 'lucide-react';
import { withCopy } from '@/i18n';
import type { ShellPart } from '@/packs/slots/shell';

// A sample pack: a reading list the agent adds to, as a page in the app.
// It sits outside src/packs, so only a build that lists its root in
// VITE_PACK_ROOTS and its name in VITE_PACKS carries it.

const shell: ShellPart = {
  routes: [
    {
      section: 'example',
      paths: ['/example'],
      load: withCopy(() => import('../ReadingList'), ['example', 'mcp']),
    },
  ],
  nav: [
    { key: '/example', icon: BookMarked, labelKey: 'sidebar.example', match: 'exact-or-sub', place: 'end' },
  ],
  opening: '/example',
};

export default shell;
