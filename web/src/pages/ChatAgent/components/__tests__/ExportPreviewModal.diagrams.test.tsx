/** The export copies the rendered report, so a diagram must be drawn first. */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor } from '@testing-library/react';
import ExportPreviewModal from '../ExportPreviewModal';

vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (key: string) => key }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const { paged, draw, layout } = vi.hoisted(() => ({ paged: vi.fn(), draw: vi.fn(), layout: { mobile: false } }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => layout.mobile }));
vi.mock('mermaid', () => ({ default: { initialize: vi.fn(), render: draw } }));
vi.mock('pagedjs', () => ({
  Previewer: class {
    preview(copy: DocumentFragment) {
      paged({ pictures: copy.querySelectorAll('.markdown-mermaid svg').length, text: copy.textContent });
      return Promise.resolve({ total: 1 });
    }
  },
}));

const REPORT = '# Report\n\n```mermaid\nflowchart TD\n  A --> B\n```';

const modal = (readFileFullFn: () => Promise<{ content: string }>) => (
  <ExportPreviewModal open onOpenChange={() => {}} content={REPORT} fileName="report.md" workspaceId="ws" readFileFullFn={readFileFullFn} />
);
const readReport = () => Promise.resolve({ content: REPORT });
const save = () => screen.getByRole('button', { name: 'filePanel:saveAsPdf' });
/** Past the frames the preview gives the text, and the pause it gives the
 *  typography controls, which redraws it once on opening. */
const aWhile = () => act(() => new Promise((resolve) => { setTimeout(resolve, 400); }));

/** Opens an export whose diagram is still being drawn. */
async function openWhileDrawing() {
  let finish!: { resolve: (drawn: { svg: string }) => void; reject: (reason: Error) => void };
  draw.mockReturnValue(new Promise((resolve, reject) => { finish = { resolve, reject }; }));
  const { rerender } = render(modal(readReport));
  await waitFor(() => expect(draw).toHaveBeenCalled());
  await aWhile();
  expect(paged).not.toHaveBeenCalled();
  expect(save()).toHaveProperty('disabled', true);
  return { ...finish, rerender };
}

it('draws an empty file as an empty page', async () => {
  render(modal(() => Promise.resolve({ content: '' })));
  await waitFor(() => expect(paged).toHaveBeenCalledWith({ pictures: 0, text: '' }));
  await aWhile();
  await waitFor(() => expect(save()).toHaveProperty('disabled', false));
  expect(document.querySelector('.export-preview-skeleton')).toBeNull();
});

describe('exporting a report with a diagram', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    layout.mobile = false;
  });

  it('waits for the picture', async () => {
    const { resolve } = await openWhileDrawing();
    await act(async () => resolve({ svg: '<svg></svg>' }));
    await waitFor(() => expect(save()).toHaveProperty('disabled', false));
    expect(paged.mock.calls[0][0].pictures).toBe(1);
  });

  it('goes ahead with the source when the diagram cannot be drawn', async () => {
    const { reject } = await openWhileDrawing();
    await act(async () => reject(new Error('Parse error')));
    await waitFor(() => expect(save()).toHaveProperty('disabled', false));
    expect(paged.mock.calls[0][0]).toMatchObject({ pictures: 0, text: expect.stringContaining('A --> B') });
  });

  it.each([['phone', true], ['desktop', false]])('draws the preview again when the window crosses into the %s layout', async (_to, mobile) => {
    layout.mobile = !mobile;
    const { resolve, rerender } = await openWhileDrawing();
    layout.mobile = mobile;
    rerender(modal(readReport));
    await act(async () => resolve({ svg: '<svg></svg>' }));
    await waitFor(() => expect(save()).toHaveProperty('disabled', false));
    expect(paged.mock.lastCall?.[0].pictures).toBe(1);
  });

  it('cannot be saved before the whole file is read', async () => {
    draw.mockResolvedValue({ svg: '<svg></svg>' });
    let arrive!: (file: { content: string }) => void;
    const reading = new Promise<{ content: string }>((resolve) => { arrive = resolve; });
    render(modal(() => reading));
    await aWhile();
    expect(save()).toHaveProperty('disabled', true);
    await act(async () => arrive({ content: REPORT }));
    await waitFor(() => expect(save()).toHaveProperty('disabled', false));
  });
});
