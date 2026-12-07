import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';

/**
 * Where a page that turns a person away sends them when the product's opening
 * page is that very page: to the chat, never back to itself, which would
 * redirect without end.
 */

vi.mock('@/hooks/useFeatures', async (original) => ({
  ...(await original<typeof import('@/hooks/useFeatures')>()),
  // Every feature off.
  useFeatures: () => ({ data: [], isPending: false }),
}));

function LocationProbe() {
  const { pathname } = useLocation();
  return <div data-testid="probe">{pathname}</div>;
}

async function main(opening: string) {
  vi.stubEnv('VITE_OPENING', opening);
  vi.resetModules();
  return import('../Main');
}

afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
});

describe('a page that turns a person away', () => {
  it('sends them to the chat when the opening page is the gated page itself', async () => {
    const { FeatureRoute } = await main('/library');
    render(
      <MemoryRouter initialEntries={['/library']}>
        <Routes>
          <Route path="/library" element={<FeatureRoute feature="org_library"><div>library</div></FeatureRoute>} />
          <Route path="/chat" element={<LocationProbe />} />
        </Routes>
      </MemoryRouter>,
    );
    expect(screen.getByTestId('probe')).toHaveTextContent(/^\/chat$/);
  });

  it('sends them to the chat when no route takes the opening page', async () => {
    const { UnknownAddress } = await main('/library/shelf');
    render(
      <MemoryRouter initialEntries={['/nowhere']}>
        <Routes>
          <Route path="/chat" element={<LocationProbe />} />
          <Route path="*" element={<UnknownAddress />} />
        </Routes>
      </MemoryRouter>,
    );
    expect(screen.getByTestId('probe')).toHaveTextContent(/^\/chat$/);
  });

  it('sends them to the opening page otherwise', async () => {
    const { UnknownAddress } = await main('/automations');
    render(
      <MemoryRouter initialEntries={['/nowhere']}>
        <Routes>
          <Route path="/automations" element={<LocationProbe />} />
          <Route path="*" element={<UnknownAddress />} />
        </Routes>
      </MemoryRouter>,
    );
    expect(screen.getByTestId('probe')).toHaveTextContent(/^\/automations$/);
  });
});
