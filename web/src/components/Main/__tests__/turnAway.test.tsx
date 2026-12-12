import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';

/**
 * Where a page that turns a person away sends them when the product's opening
 * page is that very page: to the chat, never back to itself, which would
 * redirect without end.
 */

const flags: { on: { key: string; enabled: boolean }[] } = { on: [] };

vi.mock('@/hooks/useFeatures', async (original) => ({
  ...(await original<typeof import('@/hooks/useFeatures')>()),
  // Every feature off, unless a test turns some on.
  useFeatures: () => ({ data: flags.on, isPending: false }),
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
  flags.on = [];
  vi.unstubAllEnvs();
  vi.resetModules();
});

describe('a page that turns a person away', () => {
  it('sends them to the chat when the opening page is the gated page itself', async () => {
    const { FeatureRoute } = await main('/drive');
    render(
      <MemoryRouter initialEntries={['/drive']}>
        <Routes>
          <Route path="/drive" element={<FeatureRoute features={['drive']}><div>drive</div></FeatureRoute>} />
          <Route path="/chat" element={<LocationProbe />} />
        </Routes>
      </MemoryRouter>,
    );
    expect(screen.getByTestId('probe')).toHaveTextContent(/^\/chat$/);
  });

  it('sends them to the chat when no route takes the opening page', async () => {
    const { UnknownAddress } = await main('/drive/shelf');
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

  // The knowledge base's former address, which forwards into the Drive only where both are on.
  it('opens a page that needs two features only where both are on', async () => {
    const { FeatureRoute } = await main('/chat');
    const page = () => render(
      <MemoryRouter initialEntries={['/knowledge']}>
        <Routes>
          <Route path="/knowledge" element={<FeatureRoute features={['org_library', 'drive']}><div>knowledge</div></FeatureRoute>} />
          <Route path="/chat" element={<LocationProbe />} />
        </Routes>
      </MemoryRouter>,
    );
    flags.on = [{ key: 'org_library', enabled: true }];
    const first = page();
    expect(screen.getByTestId('probe')).toHaveTextContent(/^\/chat$/);
    first.unmount();
    flags.on = [{ key: 'org_library', enabled: true }, { key: 'drive', enabled: true }];
    page();
    expect(screen.getByText('knowledge')).toBeInTheDocument();
  });
});
