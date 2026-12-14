/** The header's handle: shown only for a thread that has one, and copied on a click. */
import { describe, it, expect, vi } from 'vitest';
import React from 'react';
import { act, fireEvent, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import '@/i18n';
import { renderWithProviders, createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';

const copyText = vi.fn((_text: string) => Promise.resolve());
vi.mock('@/lib/clipboard', () => ({ copyText: (text: string) => copyText(text) }));

import { ThreadHandle } from '../ThreadHandle';

function show(handle: string | null) {
  const queryClient = createTestQueryClient();
  queryClient.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', workspace_id: 'w1', title: 'T', handle });
  return renderWithProviders(<ThreadHandle threadId="t1" />, { queryClient });
}

describe('ThreadHandle', () => {
  it('shows nothing for a thread without a handle', () => {
    show(null);
    expect(screen.queryByTestId('thread-handle')).toBeNull();
  });

  it('copies the handle and says so', async () => {
    show('nvda-margins-4821');
    const button = screen.getByRole('button', { name: 'Copy handle: nvda-margins-4821' });
    await act(async () => { fireEvent.click(button); });
    expect(copyText).toHaveBeenCalledWith('nvda-margins-4821');
    expect(screen.getByRole('status')).toHaveTextContent('Copied');
  });
});
