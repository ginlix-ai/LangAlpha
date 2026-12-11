import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { clientOs } from '@/lib/clientOs';
import { isDesktopShell } from '@/lib/desktop';
import { BrowserTabStrip } from '../BrowserTabStrip';
import type { BrowserTab } from '../browserProtocol';

const tab = (id: string, title: string, active = false, loading = false): BrowserTab =>
  ({ id, url: `https://${id.toLowerCase()}.example/`, title, active, loading });
const TABS = [tab('A', 'Results', true), tab('B', 'Article')];

vi.mock('@/lib/clientOs', () => ({ clientOs: vi.fn(() => 'mac') }));
vi.mock('@/lib/desktop', () => ({ isDesktopShell: vi.fn(() => true) }));

function strip(props: Partial<Parameters<typeof BrowserTabStrip>[0]> = {}) {
  const onShow = vi.fn();
  const onClose = vi.fn();
  const onOpen = vi.fn();
  const view = render(<BrowserTabStrip tabs={TABS} pending={[]} held onShow={onShow} onClose={onClose} onOpen={onOpen} {...props} />);
  return { onShow, onClose, onOpen, container: view.container };
}

describe('BrowserTabStrip', () => {
  it('names a blank tab New tab, whatever title its blank page gives it', () => {
    strip({ tabs: [tab('A', 'Results'), { id: 'B', url: 'about:blank', title: 'about:blank', active: true, loading: false }] });
    expect(screen.getByRole('tab', { name: 'New tab' })).toBeInTheDocument();
  });

  it('shows one tab with no close, and nothing with no tab', () => {
    strip({ tabs: [tab('A', 'Results', true)] });
    expect(screen.getByRole('tab', { name: 'Results' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Close tab/ })).toBeNull();
    expect(screen.getByRole('button', { name: 'New tab' })).toBeEnabled();
    const { container } = strip({ tabs: [] });
    expect(container).toBeEmptyDOMElement();
  });

  it('names the key on its button only in the desktop app, since a browser keeps it', () => {
    vi.mocked(isDesktopShell).mockReturnValueOnce(false);
    strip();
    const button = screen.getByRole('button', { name: 'New tab' });
    expect(button).toHaveAttribute('title', 'New tab');
    expect(button).not.toHaveAttribute('aria-keyshortcuts');
  });

  it('opens a tab from its button, or Cmd+T on a Mac and Ctrl+T elsewhere', () => {
    const { onOpen } = strip();
    const button = screen.getByRole('button', { name: 'New tab' });
    expect(button).toHaveAttribute('title', 'New tab (⌘T)');
    expect(button).toHaveAttribute('aria-keyshortcuts', 'Meta+T');
    fireEvent.click(button);
    expect(onOpen).toHaveBeenCalledTimes(1);
    const results = screen.getByRole('tab', { name: 'Results' });
    fireEvent.keyDown(results, { key: 't', metaKey: true });
    expect(onOpen).toHaveBeenCalledTimes(2);
    // Ctrl+T on a Mac is the page's, as a held key's repeats are nothing new.
    fireEvent.keyDown(results, { key: 't', ctrlKey: true });
    fireEvent.keyDown(results, { key: 't', metaKey: true, repeat: true });
    expect(onOpen).toHaveBeenCalledTimes(2);
    vi.mocked(clientOs).mockReturnValue('windows');
    try {
      fireEvent.keyDown(results, { key: 'T', ctrlKey: true });
      expect(onOpen).toHaveBeenCalledTimes(3);
    } finally {
      vi.mocked(clientOs).mockReturnValue('mac');
    }
  });

  it('waits on a tab it is opening, and opens no second meanwhile', () => {
    const { onOpen } = strip({ pending: [{ action: 'new_tab' }] });
    const button = screen.getByRole('button', { name: 'New tab' });
    expect(button).toBeDisabled();
    expect(button).toHaveAttribute('aria-busy', 'true');
    fireEvent.keyDown(screen.getByRole('tab', { name: 'Results' }), { key: 't', metaKey: true });
    expect(onOpen).not.toHaveBeenCalled();
  });

  it('switches to and closes a tab for the person holding the page', () => {
    const { onShow, onClose } = strip();
    expect(screen.getByRole('tab', { name: 'Results' })).toHaveAttribute('aria-selected', 'true');
    fireEvent.click(screen.getByRole('tab', { name: 'Article' }));
    expect(onShow).toHaveBeenCalledWith('B');
    // The tab shown is already shown.
    fireEvent.click(screen.getByRole('tab', { name: 'Results' }));
    expect(onShow).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole('button', { name: /Article$/ }));
    expect(onClose).toHaveBeenCalledWith('B');
  });

  it('shows a switch and a close as done while they are on their way', () => {
    strip({ pending: [{ action: 'show_tab', tab: 'B' }] });
    expect(screen.getByRole('tab', { name: /Article/ })).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByRole('tab', { name: 'Results' })).toHaveAttribute('aria-selected', 'false');
  });

  it('dims a tab on its way out and offers no close for the last one left', () => {
    strip({ pending: [{ action: 'close_tab', tab: 'B' }] });
    expect(screen.getByRole('tab', { name: /Article/ })).toBeDisabled();
    expect(screen.queryByRole('button', { name: /Close tab/ })).toBeNull();
  });

  it('moves between tabs with the arrows without switching, as a tab list does', () => {
    const { onShow } = strip({ tabs: [...TABS, tab('C', 'Notes')] });
    const [results, article, notes] = screen.getAllByRole('tab');
    results.focus();
    fireEvent.keyDown(results, { key: 'ArrowRight' });
    expect(article).toHaveFocus();
    fireEvent.keyDown(article, { key: 'End' });
    expect(notes).toHaveFocus();
    fireEvent.keyDown(notes, { key: 'ArrowRight' });
    expect(results).toHaveFocus();
    fireEvent.keyDown(results, { key: 'ArrowLeft' });
    expect(notes).toHaveFocus();
    // Switching takes the page from the agent, so only a press does it.
    expect(onShow).not.toHaveBeenCalled();
  });

  it('moves past a tab on its way out', () => {
    strip({ tabs: [...TABS, tab('C', 'Notes')], pending: [{ action: 'close_tab', tab: 'B' }] });
    const [results, , notes] = screen.getAllByRole('tab');
    results.focus();
    fireEvent.keyDown(results, { key: 'ArrowRight' });
    expect(notes).toHaveFocus();
  });

  it('lets the person switch and close while the agent has the page, saying that takes it', () => {
    const { onShow, onClose } = strip({ held: false });
    const article = screen.getByRole('tab', { name: 'Article' });
    expect(article.parentElement).toHaveAttribute('title', expect.stringContaining('takes control from the agent'));
    expect(screen.getByRole('button', { name: 'New tab' })).toHaveAttribute('title', expect.stringContaining('takes control from the agent'));
    fireEvent.click(article);
    expect(onShow).toHaveBeenCalledWith('B');
    fireEvent.click(screen.getByRole('button', { name: /Article$/ }));
    expect(onClose).toHaveBeenCalledWith('B');
  });
});
