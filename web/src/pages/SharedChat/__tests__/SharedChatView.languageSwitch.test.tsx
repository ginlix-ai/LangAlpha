/** The page's own words follow a language switch, the footer's link included: a `Trans` whose props never change is drawn once and kept. */
import React from 'react';
import { act, render, screen } from '@testing-library/react';
import i18n from 'i18next';
import { afterEach, expect, it, vi } from 'vitest';

vi.mock('react-router', () => ({ Link: ({ children }: { children?: React.ReactNode }) => <span>{children}</span> }));
vi.mock('../../../contexts/AuthContext', () => ({ useAuth: () => ({ isLoggedIn: false }) }));
vi.mock('../../../contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../../ChatAgent/hooks/useAnalystDispatchStatus', () => ({
  DispatchStatusProvider: ({ children }: { children: React.ReactNode }) => children,
}));
vi.mock('../../ChatAgent/components/MessageList', () => ({ default: () => null }));
vi.mock('../../ChatAgent/components/FilePanel', () => ({ default: () => null }));
vi.mock('../../ChatAgent/contexts/WorkspaceContext', () => ({
  WorkspaceProvider: ({ children }: { children?: React.ReactNode }) => <>{children}</>,
}));
vi.mock('../api', () => ({
  replaySharedThread: vi.fn(async (_token: string, onEvent: (e: unknown) => void) => onEvent({ event: 'replay_done' })),
  getSharedFiles: vi.fn(async () => []),
  sharedServePrefix: (token: string) => `/api/v1/public/shared/${token}/files/serve/`,
}));

import SharedChatView from '../SharedChatView';
import type { SharedThreadMetadata } from '../api';

afterEach(() => act(async () => { await i18n.changeLanguage('en-US'); }));

it("follows a language switch in every one of the page's own lines", async () => {
  const metadata = { kind: 'thread', thread_id: 't1', title: null, workspace_name: null, permissions: {} } as unknown as SharedThreadMetadata;
  await act(async () => { render(<SharedChatView shareToken="tok" metadata={metadata} />); });
  const footer = () => screen.getByText('LangAlpha').parentElement!.textContent;
  expect(footer()).toBe('Powered by LangAlpha');

  await act(async () => { await i18n.changeLanguage('zh-CN'); });
  expect(screen.getByRole('heading').textContent).toBe('分享的对话');
  expect(screen.getByText('这是分享的对话，仅供查看')).toBeTruthy();
  expect(footer()).toBe('由 LangAlpha 提供支持');
});
