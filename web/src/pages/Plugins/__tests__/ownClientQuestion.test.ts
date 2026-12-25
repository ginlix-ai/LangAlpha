import { act } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { renderHookWithProviders } from '@/test/utils';
import i18n from '@/i18n';
import { LoopbackRequiredError } from '@/pages/ChatAgent/utils/api/mcpOauth';
import { readConnectQuestion, setConnectQuestion } from '../connectQuestion';
import { useMcpOauthActions } from '../hooks/useMcpOauthActions';

const startMcpOauth = vi.fn();
const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/components/ui/use-toast')>()),
  toast,
}));
vi.mock('@/hooks/useMcpServers', () => ({
  useDisconnectMcpOauth: () => ({ mutateAsync: vi.fn() }),
  useRefreshMcpServerTools: () => ({ mutateAsync: vi.fn() }),
  useBrokerages: () => ({ data: [] }),
  fetchBrokerages: async () => [],
}));
vi.mock('@/pages/ChatAgent/utils/api/mcpOauth', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/mcpOauth')>()),
  startMcpOauth: (...args: unknown[]) => startMcpOauth(...args),
}));

const needsClient = {
  response: {
    status: 422,
    data: { detail: { code: 'mcp_oauth_client_required', redirect_uri: 'https://app.test/cb' } },
  },
};

/** A reconnect whose start is still waiting on the vendor. */
function reconnect() {
  let refuse!: (err: unknown) => void;
  startMcpOauth.mockReturnValueOnce(new Promise((_, reject) => (refuse = reject)));
  const { result, unmount } = renderHookWithProviders(() => useMcpOauthActions());
  const onNotStarted = vi.fn();
  act(() => result.current.connect({ name: 'drive', url: 'https://drive.test/mcp', onNotStarted }));
  return {
    actions: result,
    onNotStarted,
    unmount,
    refuse: () => act(async () => refuse(needsClient)),
  };
}

afterEach(() => act(() => setConnectQuestion(null)));

it('asks for the client when the vendor takes no other', async () => {
  const { refuse } = reconnect();
  await refuse();
  expect(readConnectQuestion()).toMatchObject({
    request: { name: 'drive' },
    ownClient: { redirectUri: 'https://app.test/cb' },
  });
});

it('leaves a question another connect opened meanwhile, and lets its own go', async () => {
  const { actions, onNotStarted, refuse } = reconnect();
  act(() =>
    actions.current.connect({
      name: 'other',
      url: 'https://other.test/mcp',
      pending: { kind: 'plugin', sourceUrl: 'https://other.test/plugin' },
    }),
  );
  const newer = readConnectQuestion();
  expect(newer?.request.name).toBe('other');

  await refuse();

  expect(readConnectQuestion()).toBe(newer);
  expect(onNotStarted).toHaveBeenCalledOnce();
});

it('asks nothing for a page the user has left', async () => {
  const { refuse, unmount } = reconnect();
  unmount();
  await refuse();
  expect(readConnectQuestion()).toBeNull();
});

it('keeps the form, and what was typed, when the client is refused', async () => {
  const { refuse } = reconnect();
  await refuse();
  startMcpOauth.mockRejectedValueOnce({ response: { status: 422, data: { detail: 'bad scope' } } });
  await act(async () =>
    readConnectQuestion()?.answer(undefined, { client_id: 'id-1', token_endpoint: '' }),
  );
  expect(readConnectQuestion()).toMatchObject({ starting: false, ownClient: {} });
});

it('says how to recover when the desktop app cannot take the callback', async () => {
  const { refuse } = reconnect();
  await refuse();
  startMcpOauth.mockRejectedValueOnce(new LoopbackRequiredError('no-listener'));
  await act(async () =>
    readConnectQuestion()?.answer(undefined, { client_id: 'id-1', token_endpoint: '' }),
  );
  expect(readConnectQuestion()).toMatchObject({ starting: false, ownClient: {} });
  const { description } = toast.mock.lastCall![0];
  expect(description).toBe(i18n.t('plugins:oauth.loopback.no-listener'));
});
