import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { BrowserTabStrip } from '../BrowserTabStrip';
import type { BrowserTab } from '../browserProtocol';

const tab = (id: string, title: string, active = false, loading = false): BrowserTab =>
  ({ id, url: `https://${id.toLowerCase()}.example/`, title, active, loading });
const TABS = [tab('A', 'Results', true), tab('B', 'Article')];

function strip(props: Partial<Parameters<typeof BrowserTabStrip>[0]> = {}) {
  const onShow = vi.fn();
  const onClose = vi.fn();
  render(<BrowserTabStrip tabs={TABS} pending={[]} held onShow={onShow} onClose={onClose} {...props} />);
  return { onShow, onClose };
}

describe('BrowserTabStrip', () => {
  it('shows nothing for one tab', () => {
    const { container } = render(
      <BrowserTabStrip tabs={[tab('A', 'Results', true)]} pending={[]} held onShow={vi.fn()} onClose={vi.fn()} />,
    );
    expect(container).toBeEmptyDOMElement();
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
    fireEvent.click(article);
    expect(onShow).toHaveBeenCalledWith('B');
    fireEvent.click(screen.getByRole('button', { name: /Article$/ }));
    expect(onClose).toHaveBeenCalledWith('B');
  });
});
