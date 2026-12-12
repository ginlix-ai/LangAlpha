import { BookMarked } from 'lucide-react';
import { withCopy } from '@/i18n';
import type { ShellPart } from '@/packs/slots/shell';
import { readingListKeys } from '../keys';
import { EXAMPLE_SIGN_IN_PATH } from '../signIn';

// A sample pack: a reading list the agent adds to, as a page in the app.
// It sits outside src/packs, so only a build that lists its root in
// VITE_PACK_ROOTS and its name in VITE_PACKS carries it.

const shell: ShellPart = {
  routes: [
    {
      section: 'example',
      paths: ['/example'],
      load: withCopy(() => import('../ReadingList'), ['example']),
    },
  ],
  // Outside the sign-in gate: where the sample's sign-in method leaves for.
  publicPages: [
    { path: EXAMPLE_SIGN_IN_PATH, load: withCopy(() => import('../ExampleSignIn'), ['example']) },
  ],
  nav: [
    { key: '/example', icon: BookMarked, labelKey: 'sidebar.example', match: 'exact-or-sub', place: 'end' },
  ],
  opening: '/example',
  feedEvents: {
    // The agent added a page, or another tab removed one.
    'example.reading_list_changed': (_event, { queryClient }) => {
      void queryClient.invalidateQueries({ queryKey: readingListKeys.all });
    },
  },
};

export default shell;
