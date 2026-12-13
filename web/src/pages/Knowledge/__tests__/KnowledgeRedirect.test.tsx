import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import type { DriveSpace } from '@/types/drive';
import KnowledgeRedirect from '@/pages/Knowledge/KnowledgeRedirect';

/**
 * The knowledge base page's former addresses forward to the Drive, which
 * shows a knowledge base as one of its spaces: the base, the entry and the
 * place in it carry over, and an address naming no base opens the first.
 */

const read: { bases: Partial<DriveSpace>[] | undefined; isPending: boolean; error: unknown } = { bases: [], isPending: false, error: null };
const asked = vi.fn();

vi.mock('@/hooks/useKnowledge', async (original) => ({
  ...(await original<typeof import('@/hooks/useKnowledge')>()),
  useKnowledgeBases: (enabled: boolean) => {
    asked(enabled);
    return read;
  },
}));

function Landed() {
  const { pathname, search } = useLocation();
  return <div data-testid="landed">{pathname + search}</div>;
}

function open(at: string) {
  return render(
    <MemoryRouter initialEntries={[at]}>
      <Routes>
        <Route path="/knowledge" element={<KnowledgeRedirect />} />
        <Route path="/library" element={<KnowledgeRedirect />} />
        <Route path="/drive" element={<Landed />} />
      </Routes>
    </MemoryRouter>,
  );
}

afterEach(() => {
  read.bases = [];
  read.isPending = false;
  read.error = null;
  asked.mockReset();
});

describe('the knowledge base page\'s former addresses', () => {
  it('carry the base, the entry and the place in it over to the Drive', () => {
    open('/knowledge?space=kb-1&entry=root-1&file=a%2Fb.md&v=2');
    expect(screen.getByTestId('landed')).toHaveTextContent(/^\/drive\?space=kb-1&entry=root-1&file=a%2Fb\.md&v=2$/);
    // A named base needs no list of them.
    expect(asked).toHaveBeenCalledWith(false);
  });

  it('open the first base, the organization\'s, where none is named', () => {
    read.bases = [{ id: 'kb-org' }, { id: 'kb-team' }];
    open('/library?entry=root-1');
    expect(screen.getByTestId('landed')).toHaveTextContent(/^\/drive\?entry=root-1&space=kb-org$/);
  });

  it('wait for the bases before deciding', () => {
    read.bases = undefined;
    read.isPending = true;
    open('/knowledge');
    expect(screen.queryByTestId('landed')).toBeNull();
  });

  it('open the person\'s own Drive with no base, or when the bases cannot be read', () => {
    open('/knowledge');
    expect(screen.getByTestId('landed')).toHaveTextContent(/^\/drive$/);
    read.bases = undefined;
    read.error = new Error('Network Error');
    open('/library');
    expect(screen.getAllByTestId('landed')[1]).toHaveTextContent(/^\/drive$/);
  });
});
