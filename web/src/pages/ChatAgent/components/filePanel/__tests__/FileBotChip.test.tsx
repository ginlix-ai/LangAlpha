import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import type { Artifact, ArtifactDestinations, ArtifactThread, DestinationBot } from '@/types/api';
import { FileBotChip } from '../FileBotChip';

const api = vi.hoisted(() => ({
  findArtifact: vi.fn(),
  getArtifactDestinations: vi.fn(),
  listDestinationThreads: vi.fn(),
  bindArtifact: vi.fn(),
  unbindArtifact: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/artifacts', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/artifacts')>()),
  ...api,
}));

const record = { artifact_id: 'art-1', workspace_id: 'ws-1', kind: 'file', path: 'a.html' } as unknown as Artifact;
const thread = (id: string): ArtifactThread => ({ thread_id: id, title: id, workspace_id: 'ws-1', usable: true, home: false });
const bots: DestinationBot[] = ['Tully', 'Pip', 'Nori', 'Scout', 'Wren'].map((name) => ({ bot_id: name, name, handle: name.toLowerCase(), avatar: null, thread_id: `th-${name}` }));
const [Tully, Pip, Nori, Scout, Wren] = bots;
const goes = (rule: ArtifactDestinations['default']['rule'], to: string | null) => (
  { rule, thread: to ? thread(to) : null, workspace_id: 'ws-1' }
);

function show(answer: Partial<ArtifactDestinations>) {
  api.getArtifactDestinations.mockResolvedValue({
    default: goes('new', null), automatic: goes('new', null), bound: null, beside: null, creator: null, bots, ...answer,
  });
  return renderWithProviders(<FileBotChip workspaceId="ws-1" path="a.html" />);
}
/** As the server lists them: the one that sent the work out leads. */
const sentByWren = {
  automatic: goes('bot', 'th-Wren'), creator: thread('th-work'), bots: [{ ...Wren, made: 'work' as const }, Tully, Pip, Nori, Scout],
};

beforeEach(() => {
  vi.clearAllMocks();
  api.findArtifact.mockResolvedValue(record);
  api.listDestinationThreads.mockResolvedValue([]);
  api.bindArtifact.mockResolvedValue(record);
  api.unbindArtifact.mockResolvedValue(record);
});

describe('the bot that has the file', () => {
  it('names the one that sent out the work, and assigns the file to another', async () => {
    const user = userEvent.setup();
    show({ default: goes('bot', 'th-Wren'), ...sentByWren });
    await user.click(await screen.findByText('Wren'));

    const menu = await screen.findByRole('menu');
    const rows = within(menu).getAllByRole('menuitemradio');
    expect(rows.map((r) => r.title)).toEqual(['Wren', 'Tully', 'Pip', 'The thread that made it']);
    expect(rows[0]).toHaveAttribute('aria-checked', 'true');
    expect(rows[0]).toHaveTextContent('sent out this work');

    await user.click(rows[2]);
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Pip'));
  });

  it.each(['the menu', 'the search'])('saves the bot that has it without an assignment when picked in %s', async (where) => {
    const user = userEvent.setup();
    show({ default: goes('bot', 'th-Wren'), ...sentByWren });
    await user.click(await screen.findByText('Wren'));
    if (where === 'the menu') {
      await user.click(await screen.findByRole('menuitemradio', { name: /Wren/ }));
    } else {
      await user.click(await screen.findByRole('menuitem', { name: 'Another bot or chat…' }));
      await user.type(await screen.findByRole('searchbox'), 'wre');
      await user.click(await screen.findByRole('menuitem', { name: /Wren/ }));
    }
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Wren'));
  });

  it('goes back to the bot it had when that is picked while another is still being saved', async () => {
    const user = userEvent.setup();
    let land!: (artifact: Artifact) => void;
    api.bindArtifact.mockReturnValueOnce(new Promise((resolve) => { land = resolve; }));
    show({ default: goes('bound', 'th-Scout'), bound: thread('th-Scout'), ...sentByWren });
    await user.click(await screen.findByText('Scout'));
    api.getArtifactDestinations.mockReturnValue(new Promise(() => {}));
    await user.click(await screen.findByRole('menuitemradio', { name: /Tully/ }));
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Tully'));
    await user.click(await screen.findByText('Scout', { selector: '.file-bot-chip-name' }));
    await user.click(await screen.findByRole('menuitemradio', { name: /Scout/ }));
    land(record);
    await waitFor(() => expect(api.bindArtifact).toHaveBeenLastCalledWith('art-1', 'th-Scout'));
    expect(await screen.findByText('Scout', { selector: '.file-bot-chip-name' })).toBeInTheDocument();
  });

  it('gives an assigned file back to the bot that sent it', async () => {
    const user = userEvent.setup();
    show({ default: goes('bound', 'th-Scout'), bound: thread('th-Scout'), ...sentByWren });
    await user.click(await screen.findByText('Scout'));
    await user.click(await screen.findByRole('menuitemradio', { name: /Wren/ }));
    // Named outright: dropping the binding would leave it to whoever is next in line by then.
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Wren'));
    expect(api.unbindArtifact).not.toHaveBeenCalled();
  });

  it('names the new one once the server has it, and unassigned the one before, though neither could be read again', async () => {
    const user = userEvent.setup();
    show({ default: goes('beside', 'th-chat'), automatic: goes('beside', 'th-chat') });
    await user.click(await screen.findByText('Assign'));
    api.getArtifactDestinations.mockRejectedValue(new Error('offline'));
    await user.click(await screen.findByRole('menuitemradio', { name: /Pip/ }));
    await user.click(await screen.findByText('Pip', { selector: '.file-bot-chip-name' }));
    await user.click(await screen.findByRole('menuitemradio', { name: 'The chat beside the file' }));
    expect(await screen.findByText('Assign')).toBeInTheDocument();
    expect(api.unbindArtifact).toHaveBeenCalledWith('art-1');
  });

  it('offers to assign a file no bot has, and says where its comments go meanwhile', async () => {
    const user = userEvent.setup();
    show({ default: goes('beside', 'th-Pip'), automatic: goes('beside', 'th-Pip') });
    await user.click(await screen.findByText('Assign'));
    expect(await screen.findByRole('menuitemradio', { name: 'The chat beside the file' })).toHaveAttribute('aria-checked', 'true');
    expect(screen.getByRole('menuitemradio', { name: /Pip/ })).toHaveAttribute('aria-checked', 'false');
  });

  it('lets go of a chat it was bound to that has since been archived, though nothing goes there now', async () => {
    const user = userEvent.setup();
    const gone = { ...thread('th-old'), usable: false };
    show({ default: goes('beside', 'th-chat'), automatic: goes('beside', 'th-chat'), bound: gone });
    await user.click(await screen.findByText('Assign'));
    await user.click(await screen.findByRole('menuitemradio', { name: 'The chat beside the file' }));
    await waitFor(() => expect(api.unbindArtifact).toHaveBeenCalledWith('art-1'));
  });

  it('finds the bots the menu leaves out', async () => {
    const user = userEvent.setup();
    show({ default: goes('bot', 'th-Wren'), ...sentByWren });
    await user.click(await screen.findByText('Wren'));
    await user.click(await screen.findByRole('menuitem', { name: 'Another bot or chat…' }));
    await user.type(await screen.findByRole('searchbox'), 'sco');
    await user.click(await screen.findByRole('menuitem', { name: 'Scout' }));
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Scout'));
  });

  it('shows nothing for a person with no bots', async () => {
    const { container } = show({ bots: [] });
    await waitFor(() => expect(api.getArtifactDestinations).toHaveBeenCalled());
    expect(container.querySelector('button')).toBeNull();
  });
});
