import { act, fireEvent, screen } from '@testing-library/react';
import { beforeEach, expect, it, vi } from 'vitest';
import { runAuthResets } from '@/lib/authResets';
import { renderWithProviders } from '@/test/utils';

const getWidgetContextSnapshot = vi.hoisted(() => vi.fn());
const attach = vi.hoisted(() => vi.fn());
vi.mock('@/lib/chatContext/contextSnapshot', () => ({ getWidgetContextSnapshot }));
vi.mock('@/lib/contextBus', () => ({ ContextBus: { attach } }));

import { RowAttachButton } from '../RowAttachButton';

const snapshot = { widget_type: 'insight.brief/row', widget_id: 'w/b', label: 'Their holdings' };

beforeEach(() => vi.clearAllMocks());

it.each([
  ['attaches a row once it has loaded', false, 1],
  ['drops a row that loads after its account has gone', true, 0],
])('%s', async (_, accountGone, attached) => {
  let load: (row: unknown) => void = () => {};
  getWidgetContextSnapshot.mockReturnValue(new Promise((resolve) => { load = resolve; }));
  renderWithProviders(<RowAttachButton instanceId="w" rowId="b" />);
  fireEvent.click(screen.getByRole('button'));

  if (accountGone) runAuthResets();
  await act(async () => load(snapshot));

  expect(attach).toHaveBeenCalledTimes(attached);
});
