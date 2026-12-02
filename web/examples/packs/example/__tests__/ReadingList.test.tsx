import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import i18n from '@/i18n';
import { api } from '@/api/client';
import { renderWithProviders } from '@/test/utils';
import copy from '../locales/example/en-US.json';
import ReadingList from '../ReadingList';

/**
 * The sample's page against the reading-list contract: the list in the
 * server's order, the empty and failed reads, and a removal that reads the
 * list again, a 404 counting as already removed.
 */

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));

const LIST = '/api/v1/example/reading-list';
const NEWER = { id: 'b2', url: 'https://example.com/newer', title: 'Newer page', added_at: '2026-12-01T10:00:00Z' };
const OLDER = { id: 'a1', url: 'https://example.org/older', title: 'Older page', added_at: '2026-11-20T10:00:00Z' };

function answer(...lists: (typeof NEWER)[][]) {
  const get = vi.spyOn(api, 'get');
  for (const items of lists) get.mockResolvedValueOnce({ data: { items }, status: 200, statusText: '', headers: {} });
  return get;
}

beforeAll(() => {
  // The suite loads finance's copy; the sample's namespace is added here.
  i18n.addResourceBundle('en-US', 'example', copy, true, true);
});

afterEach(() => {
  vi.restoreAllMocks();
  toast.mockClear();
});

describe('the reading list page', () => {
  it('lists the items in the order the server gives', async () => {
    const get = answer([NEWER, OLDER]);
    renderWithProviders(<ReadingList />);
    expect(await screen.findByText('Newer page')).toBeInTheDocument();
    const titles = screen.getAllByTestId(/^reading-item-/).map((row) => row.getAttribute('data-testid'));
    expect(titles).toEqual(['reading-item-b2', 'reading-item-a1']);
    expect(get).toHaveBeenCalledWith(LIST);
    expect(screen.getByText(/^example\.org/)).toBeInTheDocument();
  });

  it('says so when the list is empty', async () => {
    answer([]);
    renderWithProviders(<ReadingList />);
    expect(await screen.findByText(copy.empty)).toBeInTheDocument();
  });

  it('says so when the list cannot be read', async () => {
    vi.spyOn(api, 'get').mockRejectedValue(new Error('Network Error'));
    renderWithProviders(<ReadingList />);
    expect(await screen.findByText(copy.loadFailed)).toBeInTheDocument();
  });

  it('removes an item and reads the list again', async () => {
    const get = answer([NEWER, OLDER], [OLDER]);
    const remove = vi.spyOn(api, 'delete').mockResolvedValue({ data: null, status: 204, statusText: '', headers: {} });
    renderWithProviders(<ReadingList />);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Newer page from the reading list' }));
    expect(remove).toHaveBeenCalledWith(`${LIST}/b2`);
    await waitFor(() => expect(screen.queryByText('Newer page')).not.toBeInTheDocument());
    expect(screen.getByText('Older page')).toBeInTheDocument();
    expect(get).toHaveBeenCalledTimes(2);
    expect(toast).not.toHaveBeenCalled();
  });

  it('takes a 404 as the item already gone, and any other refusal as a failure', async () => {
    answer([NEWER, OLDER], [OLDER]);
    const gone = Object.assign(new Error('Request failed with status code 404'), { response: { status: 404 } });
    vi.spyOn(api, 'delete').mockRejectedValueOnce(gone);
    renderWithProviders(<ReadingList />);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Newer page from the reading list' }));
    await waitFor(() => expect(screen.queryByText('Newer page')).not.toBeInTheDocument());
    expect(toast).not.toHaveBeenCalled();

    const refused = Object.assign(new Error('Request failed with status code 500'), { response: { status: 500 } });
    vi.spyOn(api, 'delete').mockRejectedValueOnce(refused);
    vi.spyOn(api, 'get').mockResolvedValue({ data: { items: [OLDER] }, status: 200, statusText: '', headers: {} });
    await userEvent.click(screen.getByRole('button', { name: 'Remove Older page from the reading list' }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith({ variant: 'destructive', title: copy.removeFailed }));
    expect(screen.getByText('Older page')).toBeInTheDocument();
  });
});
