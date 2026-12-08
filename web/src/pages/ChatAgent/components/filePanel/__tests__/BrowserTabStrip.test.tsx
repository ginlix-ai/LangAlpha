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
  render(<BrowserTabStrip tabs={TABS} pending={[]} steering onShow={onShow} onClose={onClose} {...props} />);
  return { onShow, onClose };
}

describe('BrowserTabStrip', () => {
  it('shows nothing for one tab', () => {
    const { container } = render(
      <BrowserTabStrip tabs={[tab('A', 'Results', true)]} pending={[]} steering onShow={vi.fn()} onClose={vi.fn()} />,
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

  it('leaves the tabs to read only while the person does not hold the page', () => {
    const { onShow } = strip({ steering: false });
    expect(screen.getByRole('tab', { name: 'Article' })).toBeDisabled();
    fireEvent.click(screen.getByRole('tab', { name: 'Article' }));
    expect(onShow).not.toHaveBeenCalled();
    expect(screen.queryByRole('button', { name: /Close tab/ })).toBeNull();
  });
});
