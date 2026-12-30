import { act, screen, waitFor } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { queryKeys } from '@/lib/queryKeys';
import { renderWithProviders } from '@/test/utils';
import McpAppFrame from '../McpAppFrame';

const { readMcpAppPage } = vi.hoisted(() => ({ readMcpAppPage: vi.fn() }));
vi.mock('../../../utils/api/mcpApps', () => ({ readMcpAppPage }));

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));

const page = (html: string) => ({ html, csp: {}, permissions: {}, border: true, tools: [] });
const refused = Object.assign(new Error('gone'), { response: { status: 409 } });

it('keeps the page it opened with while the chat reads it again', async () => {
  readMcpAppPage.mockResolvedValueOnce(page('<p>first</p>'));
  const onFailed = vi.fn();
  const { queryClient } = renderWithProviders(
    <McpAppFrame
      source={{ workspaceId: 'ws', server: 'draw', tool: 'view', connector: 'c1' }}
      call={{ id: 'v1', uri: 'ui://draw/view', connector: 'c1', arguments: {}, result: { content: [] } }}
      name="Draw"
      onFailed={onFailed}
    />,
  );
  const frame = await screen.findByTitle('Draw');
  const opened = frame.getAttribute('srcdoc');
  expect(opened).toContain('first');

  for (const again of [() => Promise.resolve(page('<p>second</p>')), () => Promise.reject(refused)]) {
    readMcpAppPage.mockImplementationOnce(again);
    const calls = readMcpAppPage.mock.calls.length;
    await act(() => queryClient.invalidateQueries({ queryKey: queryKeys.mcp.all }));
    await waitFor(() => expect(readMcpAppPage).toHaveBeenCalledTimes(calls + 1));
    expect(screen.getByTitle('Draw')).toBe(frame);
    expect(frame.getAttribute('srcdoc')).toBe(opened);
    expect(onFailed).not.toHaveBeenCalled();
  }
});
