import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import i18n from '@/i18n';
import { renderWithProviders } from '@/test/utils';
import type { Automation, AutomationPayload } from '@/types/automation';
import * as api from '@/pages/Automations/utils/api';
import Automations from '@/pages/Automations/Automations';

/**
 * A pack that adds a trigger type through its slots alone: the picker offers
 * it with its mark, the form draws its editor and readout, a create sends its
 * body, and the list and the inspector print its line, with no edit to base.
 */

const level = vi.hoisted(() => (config: unknown) => (config as { level?: number } | null)?.level);

vi.mock('virtual:packs/automationTriggers', () => ({
  default: [{
    pack: 'probe',
    part: {
      kinds: {
        gauge: {
          place: { after: 'cron' },
          labelKey: 'Gauge',
          listens: true,
          line: (config: unknown) => `Gauge at ${level(config)} psi`,
          sentence: (config: unknown) => `Runs when the gauge reads ${level(config)} psi.`,
        },
      },
    },
  }],
}));
vi.mock('virtual:packs/automationForms', () => ({
  default: [{
    pack: 'probe',
    part: {
      kinds: {
        gauge: {
          defaults: { gauge_level: '' },
          read: (a: Automation) => ({ gauge_level: String(level(a.trigger_config) ?? '') }),
          fields: ['gauge_level'],
          validate: (form: Record<string, unknown>) => (form.gauge_level ? null : { messageKey: 'Name a level', section: 'when' }),
          body: (form: Record<string, unknown>) => ({ trigger_config: { level: Number(form.gauge_level) } }),
          update: (form: Record<string, unknown>) => ({ trigger_config: { level: Number(form.gauge_level) } }),
        },
      },
    },
  }],
}));
vi.mock('virtual:packs/automations', async () => {
  const { createElement: h } = await import('react');
  type Form = Record<string, string>;
  return {
    default: [{
      pack: 'probe',
      part: {
        views: {
          gauge: {
            Mark: () => h('i', { 'data-gauge-mark': '' }),
            cadenceKey: 'Gauge',
            Fields: ({ form, patch }: { form: Form; patch: (key: string, value: string) => void }) =>
              h('input', { 'aria-label': 'Gauge level', value: form.gauge_level, onChange: (e: { target: { value: string } }) => patch('gauge_level', e.target.value) }),
            Readout: ({ form }: { form: Form }) => h('p', { 'data-gauge-readout': '' }, `Fires at ${form.gauge_level || '?'} psi`),
          },
        },
      },
    }],
  };
});

// The cards' words are another slot's, which this pack leaves alone.
vi.mock('virtual:packs/automationCards', () => ({ default: [] }));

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
}));

afterEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
});

const label = (key: string) => i18n.t(key);

const GAUGE: Automation = {
  automation_id: 'auto-g',
  user_id: 'user-1',
  name: 'Boiler watch',
  description: null,
  trigger_type: 'gauge',
  cron_expression: null,
  timezone: 'America/New_York',
  trigger_config: { level: 42 },
  next_run_at: null,
  last_run_at: null,
  instruction: 'Check the boiler.',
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
  vi.mocked(api.createAutomation).mockResolvedValue({ data: GAUGE } as never);
  return renderWithProviders(<Automations />, { route });
}

describe('a trigger type a pack adds through its slots', () => {
  it('is offered where it says, edited with its fields and sent with its body', async () => {
    const { container } = renderAt('/automations?view=manage&new=custom', []);
    const group = await screen.findByRole('group', { name: label('automation:fieldWhen') });
    const options = [...group.querySelectorAll<HTMLButtonElement>('.automation-trigger-option')];
    expect(options.map((b) => b.querySelector('.automation-trigger-label')?.textContent)).toEqual([
      label('automation:triggerSchedule'),
      'Gauge',
      label('automation:once'),
    ]);
    expect(options[1].querySelector('[data-gauge-mark]')).not.toBeNull();

    fireEvent.click(options[1]);
    const levelField = await screen.findByLabelText('Gauge level');
    expect(container.querySelector('[data-gauge-readout]')?.textContent).toBe('Fires at ? psi');
    fireEvent.change(levelField, { target: { value: '42' } });
    expect(container.querySelector('[data-gauge-readout]')?.textContent).toBe('Fires at 42 psi');

    fireEvent.change(screen.getByLabelText(label('common.name')), { target: { value: 'Boiler watch' } });
    fireEvent.change(screen.getByLabelText(label('automation:instruction')), { target: { value: 'Check the boiler.' } });
    fireEvent.click(screen.getByRole('button', { name: label('common.create') }));

    await waitFor(() => expect(api.createAutomation).toHaveBeenCalled());
    const sent = vi.mocked(api.createAutomation).mock.calls[0][0] as AutomationPayload;
    expect(sent).toMatchObject({ trigger_type: 'gauge', trigger_config: { level: 42 }, name: 'Boiler watch' });
    expect(sent).not.toHaveProperty('cron_expression');
  });

  it('prints its line in the list and its sentence in the inspector, as watching', async () => {
    const { container } = renderAt('/automations?view=manage&id=auto-g', [GAUGE]);
    const pane = (await screen.findByRole('heading', { level: 2, name: GAUGE.name })).closest('article')!;
    expect(pane.querySelector('.automation-inspector-schedule')?.textContent).toBe('Runs when the gauge reads 42 psi.');
    expect(within(pane).getByText(new RegExp(label('automation:stateWatching')))).toBeInTheDocument();
    expect(container.querySelector('[data-id="auto-g"]')?.textContent).toContain('Gauge at 42 psi');
  });
});
