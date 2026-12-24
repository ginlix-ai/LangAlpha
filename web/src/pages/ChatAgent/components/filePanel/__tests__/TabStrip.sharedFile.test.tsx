/** A tab on a file shared by link holds only the link's code: the file's name is read, and stands for the list until it is. */
import { act, screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import { renderWithProviders } from '@/test/utils';
import { TabStrip } from '../TabStrip';
import type { FileTab } from '../useFileTabs';

const drive = (id: string, link: string | null): FileTab => ({ id, kind: 'drive', loc: { shared: true, link }, preview: false }) as FileTab;

it('names each shared file by its own name, whatever order the reads land in', async () => {
  const land: Record<string, (name: string) => void> = {};
  vi.spyOn(api, 'get').mockImplementation((url: string) => new Promise((resolve) => {
    const code = /share-links\/([^/]+)\/opens/.exec(url)?.[1];
    if (code) land[code] = (name) => resolve({ data: { kind: 'file', name, place: null }, status: 200, statusText: 'OK', headers: {} } as never);
  }));
  renderWithProviders(
    <TabStrip
      tabs={[drive('list', null), drive('a', 'codeA'), drive('b', 'codeB')]}
      activeId="a"
      onActivate={() => {}}
      onClose={() => {}}
      onPin={() => {}}
      onNewTab={null}
      hasChanged={() => false}
      treeOpen={false}
      onToggleTree={null}
      onPanelClose={null}
    />,
  );
  const names = () => ['list', 'a', 'b'].map((id) => document.querySelector(`[data-tab-id="${id}"]`)?.textContent);
  expect(names()).toEqual(['Shared with me', 'Shared with me', 'Shared with me']);
  await act(async () => land.codeB('Rate cuts.html'));
  await screen.findByText('Rate cuts.html');
  expect(names()).toEqual(['Shared with me', 'Shared with me', 'Rate cuts.html']);
  await act(async () => land.codeA('Chip map.md'));
  await screen.findByText('Chip map.md');
  expect(names()).toEqual(['Shared with me', 'Chip map.md', 'Rate cuts.html']);
});
