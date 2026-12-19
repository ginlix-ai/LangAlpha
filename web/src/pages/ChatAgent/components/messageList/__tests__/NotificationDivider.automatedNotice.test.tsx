/**
 * A turn of a type this build does not know replays as a notice row: a fixed
 * label, written when shown so it follows the language, and the turn's text
 * behind a "View full text" expander, never shown as the row's label.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import i18n from '@/i18n';
import type { NotificationMessage } from '@/types/chat';
import { NotificationDivider } from '../NotificationDivider';

const STORED = '<digest kind="earnings">\nThree holdings report this week.\n</digest>';

function noticeRow(over: Partial<NotificationMessage> = {}): NotificationMessage {
  return {
    id: 'history-notice-0', role: 'notification', variant: 'info', content: '',
    labelKey: 'chatView:chat.automatedNotice', timestamp: new Date(0), isHistory: true,
    detail: STORED, detailKind: 'message', ...over,
  };
}

afterEach(async () => {
  await act(() => i18n.changeLanguage('en-US'));
});

describe('NotificationDivider, automated notice', () => {
  it('labels the row with the fixed notice and keeps the stored text behind the expander', () => {
    render(<NotificationDivider message={noticeRow()} />);
    expect(screen.getByText('Automated notice')).toBeTruthy();
    expect(screen.queryByText(/Three holdings/)).toBeNull();
    expect(screen.queryByRole('button', { name: 'View summary' })).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'View full text' }));
    expect(screen.getByText(/Three holdings report this week\./).textContent).toBe(STORED);
    expect(screen.getByRole('button', { name: 'Hide full text' })).toBeTruthy();
  });

  it('shows the label with no expander when the turn stored no text', () => {
    const row = noticeRow();
    delete row.detail;
    delete row.detailKind;
    render(<NotificationDivider message={row} />);
    expect(screen.getByText('Automated notice')).toBeTruthy();
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('follows a language switch', async () => {
    render(<NotificationDivider message={noticeRow()} />);
    await act(() => i18n.changeLanguage('zh-CN'));
    expect(screen.getByText('自动通知')).toBeTruthy();
    expect(screen.getByRole('button', { name: '查看全文' })).toBeTruthy();
  });

  it('keeps the summary labels for a row that names no kind', () => {
    render(<NotificationDivider message={noticeRow({ labelKey: undefined, content: 'Context compacted', detailKind: undefined })} />);
    expect(screen.getByText('Context compacted')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'View summary' })).toBeTruthy();
  });
});
