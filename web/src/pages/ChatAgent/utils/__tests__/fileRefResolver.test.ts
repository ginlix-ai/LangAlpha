// @vitest-environment node
import { describe, it, expect } from 'vitest';
import {
  collectRecentWritePaths,
  collectWriteLog,
  downloadTarget,
  folderLinkTarget,
  linkCandidates,
  resolveExact,
  type TurnMessage,
} from '../fileRefResolver';
import type { ComputerFolders } from '../agentPaths';

describe('linkCandidates', () => {
  it('reads a link against the linking file first, then from the root', () => {
    expect(linkCandidates('charts/fig.png', 'results/report.md')).toEqual(['results/charts/fig.png', 'charts/fig.png']);
  });

  it('offers one candidate when both readings agree', () => {
    expect(linkCandidates('x.csv', 'report.md')).toEqual(['x.csv']);
  });

  it('lets a climbing link climb, against the directory it was written in', () => {
    // `../data/x.csv` inside `results/report.md` is `data/x.csv`. Normalizing
    // the `..` away first left `data/x.csv` looking like a bare root-relative
    // name, so the join produced `results/data/x.csv` and the file the link
    // named was in neither candidate.
    expect(linkCandidates('../data/x.csv', 'results/report.md')).toEqual(['data/x.csv', '../data/x.csv']);
  });

  it('does not rebase a link that names its own workspace', () => {
    // The reader's open file says nothing about where another workspace keeps
    // its files; joining produced `results/__wsref__/…`, which no workspace holds.
    expect(linkCandidates('__wsref__/ws-7/data/x.csv', 'results/report.md')).toEqual(['data/x.csv']);
  });

  it('does not rebase an absolute link', () => {
    expect(linkCandidates('/home/workspace/data/x.csv', 'results/report.md')).toEqual(['data/x.csv']);
  });
});

/**
 * A link inside an open file that climbs into a workspace's folder, read from
 * the working directory or from the file's own directory, whichever reading
 * climbs exactly out of the workspace.
 */
describe('folderLinkTarget', () => {
  const home: ComputerFolders = {
    dirName: 'Home',
    previousDirNames: ['home-old'],
    siblings: [{ workspaceId: 'ws-nvda', dirName: 'NVDA' }],
  };

  it('reads this workspace\'s own folder from its root', () => {
    expect(folderLinkTarget('../Home/notes.md', 'summary.md', home)).toEqual({ path: 'notes.md' });
    // From `reports/`, the joined reading is a nested `Home/`; the one from the
    // working directory is the one that climbs out.
    expect(folderLinkTarget('../Home/notes.md', 'reports/summary.md', home)).toEqual({ path: 'notes.md' });
    expect(folderLinkTarget('../../Home/notes.md', 'reports/summary.md', home)).toEqual({ path: 'notes.md' });
    expect(folderLinkTarget('../HOME-OLD/notes.md', null, home)).toEqual({ path: 'notes.md' });
    expect(folderLinkTarget('/home/workspace/Home/notes.md', 'reports/summary.md', home)).toEqual({ path: 'notes.md' });
    expect(folderLinkTarget('../Home/', null, home)).toEqual({ path: './' });
  });

  it('opens a sibling\'s folder in that workspace', () => {
    expect(folderLinkTarget('../NVDA/x.md', null, home)).toEqual({ workspaceId: 'ws-nvda', path: 'x.md' });
    expect(folderLinkTarget('/home/workspace/NVDA/x.md', 'reports/summary.md', home)).toEqual({ workspaceId: 'ws-nvda', path: 'x.md' });
    expect(folderLinkTarget('../../NVDA/x.md', 'reports/summary.md', home)).toEqual({ workspaceId: 'ws-nvda', path: 'x.md' });
  });

  it('opens a folder on another computer in that workspace, at its whole path there', () => {
    const SSH = '/home/nosudo/langalpha-2';
    const folders: ComputerFolders = {
      ...home,
      otherRoots: [SSH],
      otherComputers: [{ root: SSH, workspaces: [{ workspaceId: 'ws-ssh', dirName: 'ssh-e2e' }] }],
    };
    expect(folderLinkTarget(`${SSH}/ssh-e2e/x.md`, 'reports/summary.md', folders)).toEqual({ workspaceId: 'ws-ssh', path: 'x.md' });
    expect(folderLinkTarget(`${SSH}/Home/x.md`, null, folders)).toEqual({ path: 'x.md' });
    expect(folderLinkTarget(`${SSH}/notes/x.md`, null, folders)).toBeNull();
    // A climb out of the working directory stays on this computer.
    expect(folderLinkTarget('../ssh-e2e/x.md', null, folders)).toBeNull();
  });

  it('leaves a link that climbs into no workspace folder to the usual reading', () => {
    expect(folderLinkTarget('../data/x.csv', 'results/report.md', home)).toBeNull();
    expect(folderLinkTarget('notes.md', 'reports/summary.md', home)).toBeNull();
    expect(folderLinkTarget('../../../Home/notes.md', 'reports/summary.md', home)).toBeNull();
    expect(folderLinkTarget('../Home/notes.md', null, null)).toBeNull();
  });
});

describe('resolveExact', () => {
  const files = ['results/report.md', 'work/task/results/summary.md', 'data/x.csv'];

  it('opens an exact path from the list or this thread’s writes', () => {
    expect(resolveExact(['results/report.md'], files, [])).toBe('results/report.md');
    expect(resolveExact(['results/new.md'], files, ['results/new.md'])).toBe('results/new.md');
  });

  it('leaves a path that is only a suffix of a listed file to the server lookup', () => {
    expect(resolveExact(['results/summary.md'], files, [])).toBeNull();
  });
});

describe('collectRecentWritePaths', () => {
  const call = (toolName: string, path: string, order: number, isFailed = false) => ({
    toolName,
    toolCall: { args: { file_path: path } },
    isFailed,
    isComplete: true,
    toolCallResult: { content: 'ok' },
    order,
  });

  it('lists Write and Edit paths newest first, once each', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { a: call('Write', '/home/workspace/results/a.md', 1), b: call('Read', 'results/r.md', 2) } },
      { role: 'user' },
      {
        toolCallProcesses: {
          c: call('Edit', 'results/a.md', 1),
          d: call('Write', 'results/b.md', 2),
          e: call('Write', 'results/failed.md', 3, true),
        },
      },
    ];
    expect(collectRecentWritePaths(messages, 'ws')).toEqual(['results/b.md', 'results/a.md']);
  });

  it('names a write under the workspace folder by its path inside it', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { a: call('Write', '/home/workspace/Research/results/a.md', 1) } },
      { toolCallProcesses: { b: call('Edit', '/home/workspace/research-ab12/results/b.md', 1) } },
    ];
    expect(collectRecentWritePaths(messages, 'ws', { dirName: 'Research', previousDirNames: ['research-ab12'], siblings: [] })).toEqual(['results/b.md', 'results/a.md']);
  });

  it('reads a write under the computer\'s own root as it reads the stock root', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { a: call('Write', '/home/someone/langalpha/Research/results/a.md', 1) } },
    ];
    expect(collectRecentWritePaths(messages, 'ws', { dirName: 'Research', rootDir: '/home/someone/langalpha', siblings: [] })).toEqual(['results/a.md']);
  });
});

describe("a write in another workspace's folder", () => {
  const write = (path: string, computer?: string) => ({
    toolName: 'Edit', toolCall: { args: { file_path: path, computer } }, isComplete: true, toolCallResult: { content: 'ok' }, order: 1,
  });
  const folders = {
    dirName: 'Home',
    siblings: [{ workspaceId: 'ws-ai', dirName: 'AI Disruption' }],
    otherComputers: [
      { root: '', workspaces: [
        { workspaceId: 'ws-r1', dirName: 'Reports', computer: ['c-1', 'one'] },
        { workspaceId: 'ws-r2', dirName: 'Reports', computer: ['c-2', 'two'] },
        { workspaceId: 'ws-notes', dirName: 'Notes', computer: ['c-2', 'two'] },
      ] },
      { root: '/Users/me/langalpha', workspaces: [{ workspaceId: 'ws-mac', dirName: 'Mac', computer: ['c-mac', "me's mac"] }] },
    ],
  };

  it('is told from the same path in its own', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { own: write('report.html') } },
      { toolCallProcesses: { there: write('../AI Disruption/report.html') } },
    ];
    expect(collectWriteLog(messages, 'ws-home', folders)).toEqual([
      { id: 'there', workspaceId: 'ws-ai', path: 'report.html' },
      { id: 'own', workspaceId: 'ws-home', path: 'report.html' },
    ]);
    expect(collectRecentWritePaths(messages, 'ws-home', folders)).toEqual(['report.html']);
    expect(collectRecentWritePaths(messages, 'ws-home', folders, 'ws-ai')).toEqual(['report.html']);
    expect(collectRecentWritePaths(messages, 'ws-home', folders, 'ws-other')).toEqual([]);
  });

  it('is placed on the computer the call named, and left out where no workspace there holds it', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { stray: write('/Users/me/notes.md', "Me's Mac"), bare: write('report.html', "Me's Mac") } },
      { toolCallProcesses: { there: write('/Users/me/langalpha/Mac/report.html', "Me's Mac") } },
    ];
    expect(collectWriteLog(messages, 'ws-home', folders)).toEqual([{ id: 'there', workspaceId: 'ws-mac', path: 'report.html' }]);
  });

  it.each([
    ['quoted', '"R&D desk"'],
    ['escaped, as a prompt prints it', 'R&amp;D  Desk'],
    ['quoted and escaped', '`r&amp;d desk`'],
    ['by the start of its id', '4f9a1c2e'],
    ['by its quoted id', "'4f9a1c2e-0000-4000-8000-000000000000'"],
  ])('is placed where the call named the computer %s, as the server reads it', (_how, computer) => {
    const desk = { workspaceId: 'ws-desk', dirName: 'Desk', computer: ['4f9a1c2e-0000-4000-8000-000000000000', 'r&d desk'] };
    const reach = { ...folders, otherComputers: [...folders.otherComputers, { root: '/srv/work', workspaces: [desk] }] };
    const wrote = (name: string) => collectWriteLog([{ toolCallProcesses: { w: write('/srv/work/Desk/a.html', name) } }], 'ws-home', reach);
    expect(wrote(computer)).toEqual([{ id: 'w', workspaceId: 'ws-desk', path: 'a.html' }]);
    // Too short to be the start of an id, and part of a name is not the name.
    expect(wrote('4f9a')).toEqual([]);
    expect(wrote('desk')).toEqual([]);
  });

  it("is read as a call that names none when it names the thread's own computer, as the server runs it", () => {
    const own = { ...folders, computer: ['c-home', 'cloud computer'] };
    const messages: TurnMessage[] = [
      { toolCallProcesses: { here: write('report.html', 'Cloud computer'), beside: write('../AI Disruption/a.md', '"cloud computer"') } },
    ];
    expect(collectWriteLog(messages, 'ws-home', own).map((w) => [w.workspaceId, w.path]).sort()).toEqual([
      ['ws-ai', 'a.md'], ['ws-home', 'report.html'],
    ]);
  });

  it("reads a relative path from that computer's root, where the call runs, and never as a file here", () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { climb: write('../AI Disruption/a.md', 'Two'), slash: write('/Notes/a.md', 'Two') } },
      { toolCallProcesses: { sub: write('Reports/q3/a.md', 'Two'), dotted: write('./Notes/b.md', 'Two') } },
    ];
    expect(collectWriteLog(messages, 'ws-home', folders).map((w) => [w.workspaceId, w.path]).sort()).toEqual([
      ['ws-notes', 'b.md'], ['ws-r2', 'q3/a.md'],
    ]);
  });

  it('is told apart from a namesake on a computer with the same root', () => {
    const messages: TurnMessage[] = [
      { toolCallProcesses: { none: write('/home/workspace/Notes/a.md', 'One') } },
      { toolCallProcesses: { byId: write('/home/workspace/Reports/a.md', 'c-1') } },
      { toolCallProcesses: { byName: write('/home/workspace/Reports/a.md', 'Two') } },
    ];
    expect(collectWriteLog(messages, 'ws-home', folders)).toEqual([
      { id: 'byName', workspaceId: 'ws-r2', path: 'a.md' },
      { id: 'byId', workspaceId: 'ws-r1', path: 'a.md' },
    ]);
  });
});

/**
 * Save and open are the same card's two affordances, so they have to agree
 * about which file the card names. Open went through the lookup and save did
 * not, so a report the reader had just opened failed to download.
 */
describe('downloadTarget', () => {
  it('saves the path the lookup resolved, not the one the reply wrote', async () => {
    const resolve = async () => ({ status: 'resolved', path: 'work/q3/report.md' });
    expect(await downloadTarget('report.md', resolve)).toEqual({ path: 'work/q3/report.md', placed: true });
  });

  it('leaves the reference unplaced when the lookup found namesakes and could not pick', async () => {
    // Nothing occupies the reference, so the caller sends the click to the
    // panel that lists the matches rather than fetching a 404 in silence.
    expect(await downloadTarget('report.md', async () => ({ status: 'ambiguous' })))
      .toEqual({ path: 'report.md', placed: false });
    expect(await downloadTarget('report.md', async () => ({ status: 'missing' })))
      .toEqual({ path: 'report.md', placed: false });
  });

  it('saves the reference when nothing contradicts it', async () => {
    // No lookup, one that threw, one that has not looked yet, and a resolve
    // that named no path: none of these is evidence against the reference.
    expect(await downloadTarget('results/report.md', null)).toEqual({ path: 'results/report.md', placed: true });
    const throws = async () => { throw new Error('offline'); };
    expect(await downloadTarget('results/report.md', throws)).toEqual({ path: 'results/report.md', placed: true });
    expect(await downloadTarget('report.md', async () => ({ status: 'unavailable' })))
      .toEqual({ path: 'report.md', placed: true });
    expect(await downloadTarget('report.md', async () => ({ status: 'resolved', path: null })))
      .toEqual({ path: 'report.md', placed: true });
  });

  it('passes this thread’s writes as the tiebreak between namesakes', async () => {
    const seen: string[][] = [];
    await downloadTarget('report.md', async (candidates, recentWrites) => {
      seen.push(candidates, recentWrites);
      return { status: 'resolved', path: 'a/report.md' };
    }, ['a/report.md', 'b/report.md']);
    expect(seen).toEqual([['report.md'], ['a/report.md', 'b/report.md']]);
  });
});
