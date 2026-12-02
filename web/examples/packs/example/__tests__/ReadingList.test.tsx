import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import i18n from '@/i18n';
import { api } from '@/api/client';
import { renderWithProviders } from '@/test/utils';
import copy from '../locales/example/en-US.json';
import mainCopy from '../locales/+translation/en-US.json';
import ReadingList from '../ReadingList';

/**
 * The sample's page against the reading-list contract: the list in the
 * server's order, the empty and failed reads, an addition and a removal that
 * read the list again, a 404 counting as already removed, and a refused
 * addition in the pack's words for its own code or the server's sentence.
 */

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));
vi.mock('virtual:packs/refusals', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/refusals')).default }],
}));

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
  i18n.addResourceBundle('en-US', 'translation', mainCopy, true, false);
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

  it('adds a page by its address and reads the list again', async () => {
    const get = answer([OLDER], [NEWER, OLDER]);
    const post = vi.spyOn(api, 'post').mockResolvedValue({ data: NEWER, status: 201, statusText: '', headers: {} });
    renderWithProviders(<ReadingList />);
    await screen.findByText('Older page');
    const field = screen.getByRole('textbox', { name: copy.addLabel });
    await userEvent.type(field, '  https://example.com/newer  {Enter}');
    expect(post).toHaveBeenCalledWith(LIST, { url: 'https://example.com/newer' });
    expect(await screen.findByText('Newer page')).toBeInTheDocument();
    expect(get).toHaveBeenCalledTimes(2);
    expect(field).toHaveValue('');
  });

  it("words a full list in the pack's words, and a plain refusal in the server's", async () => {
    answer([OLDER]);
    const full = Object.assign(new Error('Request failed with status code 409'), {
      response: { status: 409, data: { detail: { code: 'example.list_full', message: 'Your reading list is full.', limit: 50 } } },
    });
    const bad = Object.assign(new Error('Request failed with status code 400'), {
      response: { status: 400, data: { detail: 'Not added: not a web address.' } },
    });
    vi.spyOn(api, 'post').mockRejectedValueOnce(full).mockRejectedValueOnce(bad);
    renderWithProviders(<ReadingList />);
    await screen.findByText('Older page');
    const field = screen.getByRole('textbox', { name: copy.addLabel });
    await userEvent.type(field, 'https://example.com/more');
    await userEvent.click(screen.getByRole('button', { name: copy.add }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Your reading list is full at 50 pages. Remove one to add another.');
    await userEvent.clear(field);
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    await userEvent.type(field, 'nowhere{Enter}');
    expect(await screen.findByRole('alert')).toHaveTextContent('Not added: not a web address.');
    expect(field).toHaveValue('nowhere');
  });
});
