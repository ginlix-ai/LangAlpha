import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import i18n from '@/i18n';
import { renderWithProviders } from '@/test/utils';
import type { Automation, AutomationUpdatePayload } from '@/types/automation';
import * as api from '@/pages/Automations/utils/api';
import Automations from '@/pages/Automations/Automations';
import { TRIGGER_CHOICES } from '@/pages/Automations/utils/triggerKinds';
import { AUTOMATION_TEMPLATES, STARTER_ORDER } from '@/pages/Automations/utils/templates';
import { quickPicks } from '@/pages/Automations/utils/quickPicks';
import { formStateToUpdatePayload, automationToFormState } from '@/pages/Automations/utils/form';

/**
 * A build that carries no pack, on an account whose server keeps price
 * automations: the picker, the templates and the moments are base's alone,
 * and a price automation is an automation of a type nothing claims, listed
 * by its type's name, run, paused and deleted as any other, and edited
 * without its trigger, which an edit sends back untouched.
 */

vi.mock('virtual:packs/automationTriggers', () => ({ default: [] }));
vi.mock('virtual:packs/automationForms', () => ({ default: [] }));
vi.mock('virtual:packs/automations', () => ({ default: [] }));
vi.mock('virtual:packs/automationCards', () => ({ default: [] }));
vi.mock('virtual:packs/introMarks', () => ({ default: [] }));

vi.mock('@/hooks/useHomeTimezone', () => ({ useHomeTimezone: () => 'America/New_York' }));
vi.mock('@/hooks/useWorkspaces', () => ({ useWorkspaces: () => ({ data: { workspaces: [] } }) }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('@/pages/ChatAgent/utils/api/workspaces', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  getHomeWorkspace: vi.fn(async () => ({ workspace_id: 'home-1', is_home: true })),
}));
vi.mock('@/pages/Automations/utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/Automations/utils/api')>()),
  listAutomations: vi.fn(),
  listExecutions: vi.fn(),
  listRecentRuns: vi.fn(),
  getDeliveryOptions: vi.fn(),
  createAutomation: vi.fn(),
  updateAutomation: vi.fn(),
  pauseAutomation: vi.fn(),
  resumeAutomation: vi.fn(),
  triggerAutomation: vi.fn(),
  deleteAutomation: vi.fn(),
}));

afterEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
});

const label = (key: string, opts?: Record<string, unknown>) => i18n.t(key, opts);

const PRICE_CONFIG = { symbol: 'NVDA', conditions: [{ type: 'price_above', value: 190 }], retrigger: { mode: 'one_shot' } };

const PRICE: Automation = {
  automation_id: 'auto-p',
  user_id: 'user-1',
  name: 'NVDA breakout',
  description: null,
  trigger_type: 'price',
  cron_expression: null,
  timezone: 'America/New_York',
  trigger_config: PRICE_CONFIG,
  next_run_at: null,
  last_run_at: null,
  instruction: 'Explain the move.',
  workspace_id: 'home-1',
  llm_model: null,
  thread_strategy: 'new',
  conversation_thread_id: null,
  status: 'active',
  max_failures: 3,
  failure_count: 0,
  delivery_config: null,
  created_at: '2026-09-01T00:00:00Z',
  updated_at: '2026-09-01T00:00:00Z',
  last_execution: null,
};

function renderAt(route: string, automations: Automation[]) {
  vi.mocked(api.listAutomations).mockResolvedValue({ data: { automations, total: automations.length } } as never);
  vi.mocked(api.listExecutions).mockResolvedValue({ data: { executions: [], has_more: false } } as never);
  vi.mocked(api.listRecentRuns).mockResolvedValue({ data: { executions: [], has_more: false } } as never);
  vi.mocked(api.getDeliveryOptions).mockResolvedValue({ data: { enabled: false, apps: {}, workspace_id: null } } as never);
  vi.mocked(api.updateAutomation).mockResolvedValue({ data: PRICE } as never);
  for (const call of [api.pauseAutomation, api.resumeAutomation, api.triggerAutomation, api.deleteAutomation]) {
    vi.mocked(call).mockResolvedValue({ data: {} } as never);
  }
  return renderWithProviders(<Automations />, { route });
}

describe('what a new automation offers, with no pack', () => {
  it('picks among the base trigger types, the blank start and the clock-only moments', () => {
    expect(TRIGGER_CHOICES.map((choice) => choice.id)).toEqual(['cron', 'once']);
    expect(AUTOMATION_TEMPLATES.map((tpl) => tpl.id)).toEqual(['custom']);
    expect(STARTER_ORDER).toEqual(['custom']);
    // A Friday evening in New York, when a market's moments would offer Monday's open.
    expect(quickPicks(new Date('2026-09-25T21:00:00Z'), 'America/New_York').map((p) => p.id)).toEqual(['inAnHour', 'tomorrowMorning']);
  });

  it('draws a picker of the base types', async () => {
    renderAt('/automations?view=manage&new=custom', []);
    const group = await screen.findByRole('group', { name: label('automation:fieldWhen') });
    expect([...group.querySelectorAll('.automation-trigger-label')].map((b) => b.textContent)).toEqual([
      label('automation:triggerSchedule'),
      label('automation:once'),
    ]);
  });

  it('lists the blank start alone where nothing has been made yet', async () => {
    const { container } = renderAt('/automations', []);
    await screen.findByText(label('automation:blankAutomation'));
    expect(container.textContent).not.toContain(label('automation:templateMorningBriefing'));
    expect(container.textContent).not.toContain(label('automation:templatePriceAlert'));
  });
});

describe('a price automation, with no pack', () => {
  it('is listed by its name and its type, never dropped', async () => {
    const { container } = renderAt('/automations?view=manage', [PRICE]);
    await screen.findAllByText(PRICE.name);
    const row = container.querySelector('[data-id="auto-p"]')!;
    expect(row.textContent).toContain(PRICE.name);
    expect(row.textContent).toContain('price');
    expect(container.textContent).not.toContain('NVDA ≥');
    expect(container.textContent).not.toContain('$190');
  });

  it('opens in the inspector, where it runs, pauses and is deleted as any other', async () => {
    renderAt('/automations?view=manage&id=auto-p', [PRICE]);
    const pane = (await screen.findByRole('heading', { level: 2, name: PRICE.name })).closest('article')!;
    expect(pane.querySelector('.automation-inspector-schedule')?.textContent).toBe('price');
    expect(pane.querySelector('.automation-inspector-meter')).toBeNull();

    fireEvent.click(within(pane).getByRole('button', { name: label('automation:runNow') }));
    await waitFor(() => expect(api.triggerAutomation).toHaveBeenCalledWith('auto-p'));
    fireEvent.click(within(pane).getByRole('button', { name: label('automation:pause') }));
    await waitFor(() => expect(api.pauseAutomation).toHaveBeenCalledWith('auto-p'));
    fireEvent.click(within(pane).getByRole('button', { name: label('common.delete') }));
    const confirm = await screen.findByRole('alertdialog').catch(() => screen.findByRole('dialog'));
    const buttons = within(confirm).getAllByRole('button', { name: new RegExp(label('common.delete')) });
    fireEvent.click(buttons[buttons.length - 1]);
    await waitFor(() => expect(api.deleteAutomation).toHaveBeenCalledWith('auto-p'));
  });

  it('resumes once paused', async () => {
    renderAt('/automations?view=manage&id=auto-p', [{ ...PRICE, status: 'paused' }]);
    const pane = (await screen.findByRole('heading', { level: 2, name: PRICE.name })).closest('article')!;
    fireEvent.click(within(pane).getByRole('button', { name: label('automation:resume') }));
    await waitFor(() => expect(api.resumeAutomation).toHaveBeenCalledWith('auto-p'));
  });

  it('edits without its trigger editor, and sends no trigger back', async () => {
    const { container } = renderAt('/automations?view=manage&id=auto-p', [PRICE]);
    const pane = (await screen.findByRole('heading', { level: 2, name: PRICE.name })).closest('article')!;
    fireEvent.click(within(pane).getByRole('button', { name: label('automation:edit') }));

    const group = await screen.findByRole('group', { name: label('automation:fieldWhen') });
    const choices = within(group).getAllByRole('button');
    expect(choices.map((b) => [b.textContent, b.hasAttribute('disabled')])).toEqual([['price', true]]);
    expect(container.querySelector('.automation-form-trigger')?.textContent).toBe('');

    fireEvent.change(screen.getByLabelText(label('common.name')), { target: { value: 'NVDA breakout, renamed' } });
    fireEvent.click(screen.getByRole('button', { name: label('automation:saveChanges') }));
    await waitFor(() => expect(api.updateAutomation).toHaveBeenCalled());
    const [id, payload] = vi.mocked(api.updateAutomation).mock.calls[0] as [string, AutomationUpdatePayload];
    expect(id).toBe('auto-p');
    expect(payload.name).toBe('NVDA breakout, renamed');
    for (const field of ['trigger_type', 'trigger_config', 'cron_expression', 'next_run_at'] as const) {
      expect(payload).not.toHaveProperty(field);
    }
  });

  it('keeps its trigger out of an edit even when the form under it changed', () => {
    const initial = automationToFormState(PRICE);
    const payload = formStateToUpdatePayload({ ...initial, name: 'Renamed', timezone: 'Asia/Tokyo' }, initial, PRICE, 'home-1');
    expect(payload).not.toHaveProperty('trigger_config');
    expect(payload).not.toHaveProperty('trigger_type');
    expect(payload.name).toBe('Renamed');
  });
});
