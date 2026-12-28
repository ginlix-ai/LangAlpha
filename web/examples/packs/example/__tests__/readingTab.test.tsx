import { StickyNote } from 'lucide-react';
import { expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { PackTabEmbed } from '@/components/PackTabEmbed';
import { queryKeys } from '@/lib/queryKeys';
import type { PackTabKind, PackTabProps } from '@/packs/slots/filePanel';
import { createTestQueryClient } from '@/test/utils';

interface ReadingAsk { list: string }

declare module '@/packs/wire' {
  interface PackTabAsks {
    reading: ReadingAsk;
  }
}

// Exercise a second pack's tab on a page, typed by its ask, without adding a tab to the sample app.
vi.mock('virtual:packs/filePanel', () => {
  const reading: PackTabKind<ReadingAsk, ReadingAsk> = {
    parse: () => null,
    store: (spec) => ({ ...spec }),
    id: (spec) => spec.list,
    viewOf: (ask) => ask.list || null,
    open: (ask) => ask,
    label: (spec) => ({ name: spec.list, detail: null }),
    icon: StickyNote,
  };
  const Reading = ({ spec, fixedView }: PackTabProps<ReadingAsk>) => <p>{fixedView && `List: ${spec.list}`}</p>;
  return { default: [{ pack: 'example', part: { tabs: { reading }, bodies: { reading: Reading } } }] };
});
// The suite's build carries finance alone; the server's list is taken as it is.
vi.mock('@/hooks/useServerPacks', () => {
  const offered = new Set(['example']);
  return { useSettledServerPacks: () => offered };
});

it('draws a tab of the sample\'s on a page, from its ask', async () => {
  render(<PackTabEmbed kind="reading" ask={{ list: 'unread' }} />);
  expect(await screen.findByText('List: unread')).toBeInTheDocument();
});
