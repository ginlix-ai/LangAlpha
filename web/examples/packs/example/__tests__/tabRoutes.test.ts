import { expect, it, vi } from 'vitest';
import type { PackTabView } from '@/packs/slots/filePanel';
import { tabForRoute } from '@/pages/ChatAgent/components/filePanel/tabViews';

// Exercise a second pack's route without adding a tab to the sample app.
vi.mock('virtual:packs/chat', () => {
  const reading: PackTabView = {
    width: 'document',
    askFromRoute: route => route === '/example' ? { list: 'reading' } : null,
  };
  return { default: [{ pack: 'example', part: { tabs: { reading } } }] };
});

it('opens the reading list only for its own route and an offered pack', () => {
  const offered = new Set(['example']);
  expect(tabForRoute('/example', offered)).toEqual({ kind: 'pack', packKind: 'reading', ask: { list: 'reading' } });
  expect(tabForRoute('/example/unknown', offered)).toBeNull();
  expect(tabForRoute('/example', new Set<string>())).toBeNull();
});
