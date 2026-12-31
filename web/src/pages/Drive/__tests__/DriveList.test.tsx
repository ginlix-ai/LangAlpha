import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import userEvent from '@testing-library/user-event';
import i18n from '@/i18n';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { DriveList } from '../components/DriveList';
import { DriveContext, type DriveContextValue } from '../driveContext';
import { askStub, knowledgeHere, personalHere } from './spaceFixture';
import type { DriveActions } from '../useDriveActions';

const file = (name: string): DriveEntry => ({
  id: name, path: name, name, kind: 'file', size: 1, sha256: 'a'.repeat(64), content_type: null, is_text: true, version: 1,
  created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, memo: null, undo_until: null,
});

afterEach(() => act(() => void i18n.changeLanguage('en-US')));

describe('DriveList', () => {
  it('sorts names by the language the app is in, and again when it changes', async () => {
    await act(() => i18n.changeLanguage('en-US'));
    const ctx = {
      here: personalHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
      trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
    } as DriveContextValue;
    renderWithProviders(
      <DriveContext value={ctx}>
        <DriveList dir="" entries={[file('中.md'), file('啊.md')]} loading={false} error={null} openPath={null} compact={false} upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>,
    );
    const order = () => screen.getAllByText(/^(中|啊)\.md$/).map((el) => el.textContent);
    // In English, by code point; in Chinese, by pinyin: 啊 (a) before 中 (zhong).
    expect(order()).toEqual(['中.md', '啊.md']);
    await act(() => i18n.changeLanguage('zh-CN'));
    expect(order()).toEqual(['啊.md', '中.md']);
  });

  it('marks the open file when the URL spells it in another case', () => {
    const ctx = {
      here: personalHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
      trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
    } as DriveContextValue;
    const { container } = renderWithProviders(
      <DriveContext value={ctx}>
        <DriveList dir="" entries={[file('Report.md'), file('other.md')]} loading={false} error={null} openPath="REPORT.md" compact upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>,
    );
    expect(container.querySelectorAll('.drive-row.is-active')).toHaveLength(1);
  });

  it('opens a file from its row\'s button, named by the row, or from a press anywhere on the row', () => {
    const open = vi.fn();
    const ctx = {
      here: personalHere('shared'), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open,
      trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
    } as DriveContextValue;
    renderWithProviders(
      <DriveContext value={ctx}>
        <DriveList dir="" entries={[file('Report.md')]} loading={false} error={null} openPath={null} compact upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>,
    );
    fireEvent.click(screen.getByRole('button', { name: /^Report\.md/ }));
    fireEvent.click(screen.getByText('Report.md'));
    expect(open).toHaveBeenCalledTimes(2);
  });

  it('offers no upload, new folder, trash or change in a read-only space, only a copy and a download', async () => {
    const ask = askStub();
    const trash = vi.fn();
    const ctx = {
      here: knowledgeHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
      trash, leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask,
    } as DriveContextValue;
    renderWithProviders(
      <DriveContext value={ctx}>
        <DriveList dir="" entries={[file('Report.md')]} loading={false} error={null} openPath={null} compact={false} upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>,
    );
    expect(screen.queryByRole('button', { name: /upload/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /new folder/i })).toBeNull();
    const row = screen.getByRole('button', { name: /^Report\.md/ });
    expect(row.closest('[draggable="true"]')).toBeNull();
    fireEvent.keyDown(row, { key: 'Delete' });
    fireEvent.keyDown(row, { key: 'F2' });
    expect(trash).not.toHaveBeenCalled();
    expect(ask.rename).not.toHaveBeenCalled();
    fireEvent.pointerDown(screen.getByRole('button', { name: 'More for Report.md' }), { button: 0, ctrlKey: false });
    const items = (await screen.findAllByRole('menuitem')).map((el) => el.textContent);
    expect(items).toEqual(['Copy to…', 'Download']);
  });

  it('says how a knowledge base fills when it is empty, with no upload', () => {
    const ctx = {
      here: knowledgeHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
      trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
    } as DriveContextValue;
    renderWithProviders(
      <DriveContext value={ctx}>
        <DriveList dir="" entries={[]} loading={false} error={null} openPath={null} compact={false} upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>,
    );
    expect(screen.getByText('Nothing is published here yet.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /upload/i })).toBeNull();
  });

  // jsdom lays nothing out, so the title row's give is pinned on its rules.
  it('lets a narrow list put its actions on a row of their own rather than over the view tabs', () => {
    const css = readFileSync(resolve(__dirname, '../Drive.css'), 'utf8');
    const rule = (selector: string) => css.match(new RegExp(`\\n${selector.replace('.', '\\.')} \\{([^}]*)\\}`))?.[1] ?? '';
    expect(rule('.drive-pane-title-row')).toMatch(/flex-wrap: wrap;/);
    expect(rule('.drive-views')).toMatch(/flex-shrink: 0;/);
    expect(rule('.drive-views')).not.toMatch(/min-width: 0;/);
    expect(rule('.drive-pane-actions')).toMatch(/margin-left: auto;/);
  });
  it('held to an entry, names neither the space nor the folders above the entry', () => {
    const ctx = {
      here: knowledgeHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
      trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'panel' as const, fileCrumbs: false, ask: askStub(),
      within: { path: 'pack', name: 'pack' },
    } as DriveContextValue;
    const list = (dir: string) => (
      <DriveContext value={ctx}>
        <DriveList dir={dir} entries={[file(`${dir}/a.md`)]} loading={false} error={null} openPath={null} compact upload={vi.fn()} onRetry={vi.fn()} />
      </DriveContext>
    );
    const { rerender } = renderWithProviders(list('pack/sub'));
    expect(screen.queryByRole('heading', { level: 1 })).toBeNull();
    const crumbs = screen.getByRole('navigation');
    expect([...crumbs.querySelectorAll('button')].map((b) => b.textContent)).toEqual(['pack', 'sub']);
    // At the entry itself there is no way further up to show.
    rerender(list('pack'));
    expect(screen.queryByRole('navigation')).toBeNull();
  });

  describe('a long folder', () => {
    const real = window.IntersectionObserver;
    let near: (el: Element) => void;
    beforeEach(() => {
      window.IntersectionObserver = class {
        constructor(callback: IntersectionObserverCallback) {
          near = (target) => act(() => callback([{ isIntersecting: true, target } as unknown as IntersectionObserverEntry], {} as IntersectionObserver));
        }
        observe = vi.fn();
        unobserve = vi.fn();
        disconnect = vi.fn();
      } as unknown as typeof IntersectionObserver;
    });
    afterEach(() => { window.IntersectionObserver = real; });

    const show = (openPath: string | null = null) => {
      const ctx = {
        here: personalHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
        trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask: askStub(),
      } as DriveContextValue;
      // By size, the last by name comes first.
      const entries = Array.from({ length: 300 }, (_, i) => ({ ...file(`note-${String(i).padStart(3, '0')}.md`), size: i }));
      renderWithProviders(
        <DriveContext value={ctx}>
          <DriveList dir="" entries={entries} loading={false} error={null} openPath={openPath} compact={false} upload={vi.fn()} onRetry={vi.fn()} />
        </DriveContext>,
      );
    };
    const row = (n: string) => screen.getByTestId(`drive-row-note-${n}.md`);
    const isFull = (n: string) => row(n).querySelector('.drive-col-when') !== null;

    it('draws a row in full once it is near the view, and so from then on', async () => {
      show();
      expect(screen.getAllByRole('listitem')).toHaveLength(300);
      expect(row('250')).toHaveTextContent('note-250.md');
      expect(isFull('250')).toBe(false);
      expect(within(row('250')).getByRole('button', { name: 'note-250.md' })).toBeInTheDocument();
      near(row('250'));
      expect(isFull('250')).toBe(true);
      expect(isFull('249')).toBe(false);

      const first = row('000');
      await userEvent.click(screen.getByRole('button', { name: 'Size' }));
      expect(row('000')).toBe(first);
      expect(isFull('000')).toBe(true);
    });

    it('draws the open file in full wherever it is', () => {
      show('note-250.md');
      expect(within(row('250')).getByRole('button', { current: true })).toBeInTheDocument();
      expect(isFull('250')).toBe(true);
    });

    it('steps the arrow keys onto a row that is not near yet', async () => {
      show();
      act(() => row('049').querySelector<HTMLElement>('[data-drive-row]')!.focus());
      await userEvent.keyboard('{ArrowDown}');
      expect(row('050')).toContainElement(document.activeElement as HTMLElement);
      expect(isFull('050')).toBe(true);
      await userEvent.keyboard('{ArrowDown}');
      expect(row('051')).toContainElement(document.activeElement as HTMLElement);
    });
  });
});
