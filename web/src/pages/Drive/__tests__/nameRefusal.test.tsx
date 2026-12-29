import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import i18n from 'i18next';
import { describe, expect, it, vi } from 'vitest';
import { ApiError } from '@/api/client';
import { NameDialog } from '../components/DriveDialogs';
import { driveRefusal } from '../driveRefusal';

const refusal = (detail: object, status = 422) => new ApiError('refused', 'ERR_BAD_REQUEST', { status, data: { detail }, headers: {}, statusText: '' });
const field = (detail: object, locale = 'zh-CN') =>
  driveRefusal(refusal(detail), i18n.getFixedT(locale), { subject: '笔记', failed: 'failed', locale, usage: null }).field;

describe('a refused name', () => {
  const rules = ['name_too_long', 'path_too_long', 'too_deep', 'dot_name', 'edge_space', 'control_character'];
  it.each(rules)('for %s is said in the language of the app, and in no bytes', (reason) => {
    const said = (locale: string) => field({ type: 'invalid_path', message: 'A name is at most 255 bytes', reason }, locale);
    expect(said('zh-CN')).toMatch(/[\u4e00-\u9fff]/);
    expect(said('zh-CN')).not.toMatch(/字节|byte/);
    expect(said('en-US')).not.toMatch(/byte|drive:/);
    expect(new Set(rules.map((r) => field({ type: 'invalid_path', message: 'x', reason: r }))).size).toBe(rules.length);
  });

  it('that is taken is said so too, by what is in the way', () => {
    expect(field({ type: 'exists', message: 'Notes already exists' })).toBe('这里已经有名为 笔记 的文件或文件夹。');
    expect(field({ type: 'is_folder', message: 'Notes is a folder' })).toBe('这里已经有名为 笔记 的文件夹。');
    expect(field({ type: 'not_folder', message: 'Notes is a file, not a folder' })).toBe('笔记 放不进去：那个位置是文件，不是文件夹。');
    expect(field({ type: 'not_folder', message: 'x', blocked_by: '研究/Q3' })).toBe('笔记 放不进去：研究/Q3 是文件，不是文件夹。');
  });

  it('keeps the sentence of a server that names no rule', () => {
    expect(field({ type: 'invalid_path', message: 'A folder cannot move into itself' })).toBe('A folder cannot move into itself');
    expect(field({ type: 'invalid_path' }, 'en-US')).toBe('The Drive cannot use the name 笔记.');
  });
});

describe('NameDialog', () => {
  it.each(['.', '..'])('says why %s is no name, and sends it nowhere', async (name) => {
    const onSubmit = vi.fn();
    render(<NameDialog ask={{ kind: 'folder', dir: 'a' }} onClose={vi.fn()} onSubmit={onSubmit} />);
    fireEvent.change(screen.getByRole('textbox'), { target: { value: name } });
    expect(screen.queryByRole('alert')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('A name cannot be . or ..'));
    expect(onSubmit).not.toHaveBeenCalled();
    // A name that goes on from there is one.
    fireEvent.change(screen.getByRole('textbox'), { target: { value: `${name}env` } });
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByRole('button', { name: 'Create' })).toBeEnabled();
  });

  it('says a pasted page of text is too long, and leaves the server the name it can judge', async () => {
    const onSubmit = vi.fn().mockResolvedValue({ ok: true });
    render(<NameDialog ask={{ kind: 'folder', dir: 'a' }} onClose={vi.fn()} onSubmit={onSubmit} />);
    fireEvent.change(screen.getByRole('textbox'), { target: { value: 'x'.repeat(3000) } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('That name is too long.'));
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.change(screen.getByRole('textbox'), { target: { value: '文'.repeat(255) } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(onSubmit).toHaveBeenCalledWith('文'.repeat(255)));
  });
});
