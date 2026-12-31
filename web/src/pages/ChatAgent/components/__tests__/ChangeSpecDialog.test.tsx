/**
 * The seed a low-disk machine opens the dialog on must be a tier the plan
 * allows. The quota that decides that arrives after the dialog opens, so the
 * dialog is rendered first without it and then handed the answer.
 *
 * `@/config/hostMode` is mocked to platform mode: a blocked tier only exists
 * there, and `web/.env` would otherwise decide the mode for the run.
 */
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { ComputerProviderOption, UnsavedFile, WorkspaceCapacity, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({
  HOST_MODE: 'platform',
  isPlatformMode: true,
  APP_ENTRY_PATH: '/app',
}));

import ChangeSpecDialog from '../ChangeSpecDialog';

const LOW_DISK = {
  name: 'Alpha Research',
  kind: 'daytona',
  resource_tier: 'standard',
  status: 'running',
  spec_change: null,
  disk: {
    used_bytes: 9.6 * 1024 ** 3,
    total_bytes: 10 * 1024 ** 3,
    free_bytes: 0.4 * 1024 ** 3,
    measured_at: '2026-09-24T18:00:00Z',
    level: 'critical',
  },
} as const;

const NOT_ON_PLAN: WorkspaceQuota = { performance: { used: 0, limit: 0 }, max: null, always_on: null };
const ON_PLAN: WorkspaceQuota = { performance: { used: 0, limit: 2 }, max: null, always_on: null };
// A plan has one slot for a computer bigger than Small, open at every size up
// to its largest, and each size counts every computer held in it.
const PRO: WorkspaceQuota = {
  performance: { used: 0, limit: 1 },
  max: { used: 0, limit: 1 },
  xlarge: { used: 0, limit: 0 },
  always_on: null,
};
const MAX_PLAN: WorkspaceQuota = { ...PRO, xlarge: { used: 0, limit: 1 } };

/** The quota once the user holds one computer bigger than Small. */
function holdingOne(quota: WorkspaceQuota): WorkspaceQuota {
  const held = (c: WorkspaceCapacity | null | undefined) => (c ? { ...c, used: 1 } : null);
  return { ...quota, performance: held(quota.performance), max: held(quota.max), xlarge: held(quota.xlarge) };
}

// As `GET /computers/providers` lists them: Daytona runs three sizes, E2B four.
const DAYTONA: ComputerProviderOption = {
  kind: 'daytona',
  is_default: true,
  allowed: null,
  tiers: [
    { tier: 'standard', cpu: 1, memory_gib: 2, disk_gib: 5 },
    { tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 10 },
    { tier: 'max', cpu: 2, memory_gib: 8, disk_gib: 10 },
  ],
};
const E2B: ComputerProviderOption = {
  kind: 'e2b',
  is_default: false,
  allowed: true,
  tiers: [...(DAYTONA.tiers ?? []), { tier: 'xlarge', cpu: 4, memory_gib: 8, disk_gib: 20 }],
};

function radio(name: string) {
  return screen.getByRole('radio', { name: new RegExp(`^${name}`) });
}

function apply() {
  return screen.getByRole('button', { name: /^(Change size|Back up and change spec)$/ });
}

describe('ChangeSpecDialog, seeding on a low-disk machine', () => {
  it('falls back to the current tier once the quota says the step up is not on the plan', async () => {
    const onSubmit = vi.fn();
    const { rerender } = renderWithProviders(
      <ChangeSpecDialog target={LOW_DISK} onClose={() => {}} onSubmit={onSubmit} busy={false} quota={undefined} />,
    );
    // Before the quota lands the step up is the seed, as on a plan that allows it.
    expect(radio('Medium')).toBeChecked();

    rerender(
      <ChangeSpecDialog target={LOW_DISK} onClose={() => {}} onSubmit={onSubmit} busy={false} quota={NOT_ON_PLAN} />,
    );
    expect(radio('Medium')).toBeDisabled();
    expect(radio('Medium')).not.toBeChecked();
    expect(radio('Small')).toBeChecked();
    expect(apply()).toBeDisabled();
    await userEvent.click(apply());
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it('keeps the step up, and Apply, when the plan allows it', () => {
    renderWithProviders(
      <ChangeSpecDialog target={LOW_DISK} onClose={() => {}} onSubmit={() => {}} busy={false} quota={ON_PLAN} />,
    );
    expect(radio('Medium')).toBeChecked();
    expect(apply()).toBeEnabled();
  });

  it('does not overwrite a pick the user made before the quota landed', async () => {
    const { rerender } = renderWithProviders(
      <ChangeSpecDialog target={LOW_DISK} onClose={() => {}} onSubmit={() => {}} busy={false} quota={undefined} />,
    );
    await userEvent.click(radio('Large'));
    rerender(
      <ChangeSpecDialog target={LOW_DISK} onClose={() => {}} onSubmit={() => {}} busy={false} quota={NOT_ON_PLAN} />,
    );
    expect(radio('Large')).toBeChecked();
    expect(apply()).toBeEnabled();
  });
});

describe('ChangeSpecDialog, after an interrupted change', () => {
  // The row still reads the target until the next claim reverts it.
  const INTERRUPTED = {
    ...LOW_DISK,
    disk: null,
    resource_tier: 'performance',
    spec_change: {
      target_tier: 'performance',
      from_tier: 'standard',
      state: 'failed',
      error: { code: 'interrupted', message: 'interrupted', files: [] as UnsavedFile[] },
      started_at: '2026-09-24T18:00:00Z',
    },
  } as const;

  it('treats the tier it came from as current, so the target can be retried', async () => {
    renderWithProviders(
      <ChangeSpecDialog target={INTERRUPTED} onClose={() => {}} onSubmit={() => {}} busy={false} quota={ON_PLAN} />,
    );
    expect(radio('Small')).toBeChecked();
    // Current is the tier it runs at, not the one the row still names.
    expect(radio('Small')).toHaveAccessibleDescription(/^Current/);
    expect(radio('Medium')).not.toHaveAccessibleDescription(/Current/);
    expect(apply()).toBeDisabled();
    await userEvent.click(radio('Medium'));
    expect(apply()).toBeEnabled();
  });

  // The row's own numbers are the target's too.
  it.each([['named sizes', {}], ['dials', { sizes: { cpu: [1, 2], memory_gib: [2, 4, 8], disk_gib: [5, 10] } }]])(
    'retries the target where the row gives its numbers, with %s', async (_, more) => {
      const onSubmit = vi.fn();
      const target = { ...INTERRUPTED, spec: { cpu: 2, memory_gib: 4, disk_gib: 10 } };
      renderWithProviders(
        <ChangeSpecDialog target={target} onClose={() => {}} onSubmit={onSubmit} busy={false} quota={ON_PLAN} provider={{ ...DAYTONA, ...more }} />,
      );
      const change = () => screen.getByRole('button', { name: 'Change size' });
      expect(change()).toBeDisabled();
      await userEvent.click('sizes' in more ? screen.getByRole('button', { name: 'Medium' }) : radio('Medium'));
      await userEvent.click(change());
      expect(onSubmit).toHaveBeenCalledWith('performance', null);
    });

  it('judges the slot by the size the row holds, as the server does', () => {
    // A Large moved to Small and was interrupted after the row took Small, and
    // another Large now holds the slot: the server counts this one as Small.
    const movedDown = {
      ...INTERRUPTED,
      resource_tier: 'standard',
      spec_change: { ...INTERRUPTED.spec_change, target_tier: 'standard', from_tier: 'max' },
    } as const;
    renderWithProviders(
      <ChangeSpecDialog target={movedDown} onClose={() => {}} onSubmit={() => {}} busy={false} quota={holdingOne(PRO)} />,
    );
    expect(radio('Medium')).toBeDisabled();
    expect(radio('Medium')).toHaveAccessibleDescription(/^None left/);
  });
});

describe('ChangeSpecDialog, the current tier', () => {
  const HEALTHY = { ...LOW_DISK, disk: null };

  it('reads "Current", and holds Apply until another tier is picked', async () => {
    renderWithProviders(
      <ChangeSpecDialog target={HEALTHY} onClose={() => {}} onSubmit={() => {}} busy={false} quota={ON_PLAN} />,
    );
    expect(radio('Small')).toBeChecked();
    expect(radio('Small')).toHaveAccessibleDescription(/^Current/);
    expect(radio('Large')).not.toHaveAccessibleDescription(/Current/);
    expect(apply()).toBeDisabled();

    await userEvent.click(radio('Medium'));
    expect(apply()).toBeEnabled();
    await userEvent.click(radio('Small'));
    expect(apply()).toBeDisabled();
  });

  it("keeps Current over the plan's count, which the current tier doesn't draw on", () => {
    const quota: WorkspaceQuota = { performance: { used: 1, limit: 2 }, max: null, always_on: null };
    renderWithProviders(
      <ChangeSpecDialog
        target={{ ...HEALTHY, resource_tier: 'performance' }}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        quota={quota}
      />,
    );
    expect(radio('Medium')).toHaveAccessibleDescription(/^Current/);
    expect(radio('Medium')).not.toHaveAccessibleDescription(/left/);
  });
});

describe("ChangeSpecDialog, the provider's sizes", () => {
  const HEALTHY = { ...LOW_DISK, disk: null };
  const LARGE_LOW_DISK = { ...LOW_DISK, resource_tier: 'max' } as const;

  it('describes each size with the machine the provider runs', () => {
    renderWithProviders(
      <ChangeSpecDialog target={HEALTHY} onClose={() => {}} onSubmit={() => {}} busy={false} provider={E2B} />,
    );
    expect(radio('Large')).toHaveAccessibleDescription(/^2 vCPU\s*·\s*8 GB RAM\s*·\s*10 GB disk$/);
    expect(radio('Extra Large')).toHaveAccessibleDescription(/^4 vCPU\s*·\s*8 GB RAM\s*·\s*20 GB disk$/);
  });

  it('offers Extra Large only where the provider runs it', () => {
    renderWithProviders(
      <ChangeSpecDialog target={HEALTHY} onClose={() => {}} onSubmit={() => {}} busy={false} provider={DAYTONA} />,
    );
    expect(screen.getAllByRole('radio')).toHaveLength(3);
    expect(screen.queryByRole('radio', { name: /^Extra Large/ })).not.toBeInTheDocument();
  });

  it('seeds a low-disk Large machine on the next size only where there is one', () => {
    const { unmount } = renderWithProviders(
      <ChangeSpecDialog target={LARGE_LOW_DISK} onClose={() => {}} onSubmit={() => {}} busy={false} provider={DAYTONA} />,
    );
    expect(radio('Large')).toBeChecked();
    unmount();

    renderWithProviders(
      <ChangeSpecDialog target={LARGE_LOW_DISK} onClose={() => {}} onSubmit={() => {}} busy={false} provider={E2B} />,
    );
    expect(radio('Extra Large')).toBeChecked();
  });

  it('holds Extra Large when it is not on the plan, and says where to get it', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={LARGE_LOW_DISK}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={E2B}
        quota={{ ...ON_PLAN, xlarge: { used: 0, limit: 0 } }}
      />,
    );
    expect(radio('Extra Large')).toBeDisabled();
    expect(radio('Extra Large')).toHaveAccessibleDescription(/^Not on your plan/);
    expect(radio('Large')).toBeChecked();
    expect(screen.getByTestId('spec-plan-cta')).toBeInTheDocument();
  });

  it('seeds a low-disk Small machine on a Pro plan on Medium, the smallest size with more disk', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={LOW_DISK}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={DAYTONA}
        quota={PRO}
      />,
    );
    expect(radio('Medium')).toBeChecked();
    expect(radio('Large')).toBeEnabled();
    expect(apply()).toBeEnabled();
  });

  it('opens every size of a Max plan, with no upgrade line', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={E2B}
        quota={MAX_PLAN}
      />,
    );
    expect(radio('Medium')).toBeEnabled();
    expect(radio('Large')).toBeEnabled();
    expect(radio('Extra Large')).toBeEnabled();
    expect(screen.queryByTestId('spec-plan-cta')).not.toBeInTheDocument();
  });

  it('shows names alone and keeps the current size for a provider no longer offered', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={{ ...HEALTHY, resource_tier: 'xlarge' }}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={undefined}
      />,
    );
    expect(screen.getAllByRole('radio').map((r) => r.getAttribute('value'))).toEqual([
      'standard',
      'performance',
      'max',
      'xlarge',
    ]);
    expect(radio('Extra Large')).toBeChecked();
    expect(radio('Extra Large')).toHaveAccessibleDescription(/^Current$/);
    expect(radio('Small')).not.toHaveAccessibleDescription(/vCPU/);
  });
});

describe('ChangeSpecDialog, the slot a larger computer holds', () => {
  const HEALTHY = { ...LOW_DISK, disk: null };

  it('moves a Large on a Pro plan to Medium in the slot it holds', async () => {
    const onSubmit = vi.fn();
    renderWithProviders(
      <ChangeSpecDialog
        target={{ ...HEALTHY, resource_tier: 'max' }}
        onClose={() => {}}
        onSubmit={onSubmit}
        busy={false}
        provider={E2B}
        quota={holdingOne(PRO)}
      />,
    );
    expect(radio('Medium')).toBeEnabled();
    expect(radio('Medium')).toHaveAccessibleDescription(/^2 vCPU/);
    // The slot is this computer's own, so there is nothing to say of it.
    expect(screen.queryByTestId('tier-slot')).not.toBeInTheDocument();
    expect(radio('Large')).toHaveAccessibleDescription(/^Current/);
    expect(radio('Extra Large')).toBeDisabled();
    expect(radio('Extra Large')).toHaveAccessibleDescription(/^Not on your plan/);
    expect(screen.getByTestId('spec-plan-cta')).toBeInTheDocument();

    await userEvent.click(radio('Medium'));
    await userEvent.click(apply());
    expect(onSubmit).toHaveBeenCalledWith('performance', null);
  });

  it('opens every other larger size on a Max plan to the Medium that holds its slot', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={{ ...HEALTHY, resource_tier: 'performance' }}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={E2B}
        quota={holdingOne(MAX_PLAN)}
      />,
    );
    expect(radio('Large')).toBeEnabled();
    expect(radio('Extra Large')).toBeEnabled();
    expect(screen.queryByTestId('spec-plan-cta')).not.toBeInTheDocument();
  });

  it('holds every larger size for a Small while another computer fills the slot', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={E2B}
        quota={holdingOne(MAX_PLAN)}
      />,
    );
    for (const name of ['Medium', 'Large', 'Extra Large']) {
      expect(radio(name)).toBeDisabled();
      expect(radio(name)).toHaveAccessibleDescription(/^None left/);
    }
    expect(screen.getByTestId('tier-slot')).toHaveTextContent("Your plan's computer larger than Small is in use.");
  });
});

describe('ChangeSpecDialog, opened for the size its opener needs', () => {
  const HEALTHY = { ...LOW_DISK, disk: null };
  const PLAN_PAGE = 'https://console.example.com/plans?return=%2Fsettings';

  it('picks that size on open where the plan allows it', () => {
    renderWithProviders(
      <ChangeSpecDialog target={HEALTHY} onClose={() => {}} onSubmit={() => {}} busy={false} provider={DAYTONA} quota={ON_PLAN} request={{ tier: 'performance', planUrl: null, leadKey: 'lead.key' }} />,
    );
    expect(radio('Medium')).toBeChecked();
    expect(radio('Small')).toHaveAccessibleDescription(/^Current/);
    expect(apply()).toBeEnabled();
  });

  it('never seeds below the size the computer has reached since the request was read', () => {
    const request = { tier: 'performance' as const, planUrl: null, leadKey: 'computers:computer.spec.planLimited' };
    const dialog = (target: React.ComponentProps<typeof ChangeSpecDialog>['target']) => (
      <ChangeSpecDialog target={target} onClose={() => {}} onSubmit={() => {}} busy={false} provider={DAYTONA} quota={PRO} request={request} />
    );
    const { rerender } = renderWithProviders(dialog(HEALTHY));
    expect(radio('Medium')).toBeChecked();
    rerender(dialog({ ...HEALTHY, resource_tier: 'max' }));
    expect(radio('Large')).toBeChecked();
    expect(radio('Medium')).not.toBeChecked();
  });

  it('opens on the current size without a wanted one', () => {
    renderWithProviders(
      <ChangeSpecDialog target={HEALTHY} onClose={() => {}} onSubmit={() => {}} busy={false} provider={DAYTONA} quota={ON_PLAN} />,
    );
    expect(radio('Small')).toBeChecked();
  });

  it('keeps the current size where the plan leaves that size off, and sends the upgrade hint to the opener\'s plan page', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={DAYTONA}
        quota={NOT_ON_PLAN}
        request={{ tier: 'performance', planUrl: PLAN_PAGE, leadKey: 'computers:computer.spec.planLimited' }}
      />,
    );
    expect(radio('Medium')).toBeDisabled();
    expect(radio('Small')).toBeChecked();
    expect(apply()).toBeDisabled();
    expect(within(screen.getByTestId('spec-plan-cta')).getByRole('link', { name: 'Upgrade plan' })).toHaveAttribute('href', PLAN_PAGE);
  });

  it('leads the upgrade hint with what the opener needs the size for, where the plan keeps it closed', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={DAYTONA}
        quota={NOT_ON_PLAN}
        request={{ tier: 'performance', planUrl: PLAN_PAGE, leadKey: 'Claude Code needs Medium.' }}
      />,
    );
    expect(within(screen.getByTestId('spec-plan-cta')).getByText('Claude Code needs Medium.')).toBeInTheDocument();
  });

  it('opens the plan page in a new tab, or in this one where the page under it has nothing to lose', () => {
    const show = (planInPlace: boolean) => renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={DAYTONA}
        quota={NOT_ON_PLAN}
        request={{ tier: 'performance', planUrl: PLAN_PAGE, leadKey: 'computers:computer.spec.planLimited' }}
        planInPlace={planInPlace}
      />,
    );
    const link = () => within(screen.getByTestId('spec-plan-cta')).getByRole('link', { name: 'Upgrade plan' });
    const { unmount } = show(false);
    expect(link()).toHaveAttribute('target', '_blank');
    unmount();
    show(true);
    expect(link()).toHaveAttribute('href', PLAN_PAGE);
    expect(link()).not.toHaveAttribute('target');
  });

  it('keeps the current size where the provider offers no such size', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={HEALTHY}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        provider={{ ...DAYTONA, tiers: DAYTONA.tiers?.filter((s) => s.tier !== 'performance') }}
        quota={ON_PLAN}
        request={{ tier: 'performance', planUrl: null, leadKey: 'computers:computer.spec.planLimited' }}
      />,
    );
    expect(radio('Small')).toBeChecked();
  });
});

describe('ChangeSpecDialog, what a change keeps', () => {
  it('says unpushed git work is lost, whether the computer is running or stopped', () => {
    const HEALTHY = { ...LOW_DISK, disk: null };
    for (const status of ['running', 'stopped'] as const) {
      const { unmount } = renderWithProviders(
        <ChangeSpecDialog target={{ ...HEALTHY, status }} onClose={() => {}} onSubmit={() => {}} busy={false} quota={ON_PLAN} />,
      );
      expect(screen.getByText(/Unpushed git commits, branches and stashes on this computer are not kept\./)).toBeInTheDocument();
      unmount();
    }
  });

  it('is read as the dialog\'s description when it opens', () => {
    renderWithProviders(
      <ChangeSpecDialog target={{ ...LOW_DISK, disk: null }} onClose={() => {}} onSubmit={() => {}} busy={false} quota={ON_PLAN} />,
    );
    expect(screen.getByRole('dialog')).toHaveAccessibleDescription(/Unpushed git commits, branches and stashes on this computer are not kept\.$/);
  });

  it('says a provider that moves the disk keeps installed programs, and warns of no git work lost', () => {
    renderWithProviders(
      <ChangeSpecDialog
        target={{ ...LOW_DISK, disk: null }}
        onClose={() => {}}
        onSubmit={() => {}}
        busy={false}
        quota={ON_PLAN}
        provider={{ ...DAYTONA, keeps_disk_on_resize: true }}
      />,
    );
    expect(screen.getByTestId('size-effects')).toHaveTextContent('Kept: your files, installed programs and git history.');
    expect(screen.queryByText(/unpushed git/i)).not.toBeInTheDocument();
  });
});

describe("ChangeSpecDialog, a size of the user's own", () => {
  const SIZED: ComputerProviderOption = {
    ...E2B, sizes: { cpu: [1, 2, 4], memory_gib: [2, 4, 6, 8], disk_gib: [5, 10, 20, 30] },
  };
  const OWN = { ...LOW_DISK, kind: 'e2b', disk: null, resource_tier: 'c2-m6-d10' } as const;
  const slide = (name: RegExp, notch: number) => (
    fireEvent.change(screen.getByRole('slider', { name }), { target: { value: String(notch) } }));
  const slider = (name: RegExp) => screen.getByRole('slider', { name });

  function open(target: Parameters<typeof ChangeSpecDialog>[0]['target'], quota?: WorkspaceQuota) {
    const onSubmit = vi.fn();
    renderWithProviders(
      <ChangeSpecDialog target={target} onClose={() => {}} onSubmit={onSubmit} busy={false} provider={SIZED} quota={quota} />,
    );
    return onSubmit;
  }

  it('starts on the size it has, and sends the new one in numbers', async () => {
    const onSubmit = open(OWN);
    expect(slider(/Memory/)).toHaveAttribute('aria-valuetext', '6 GB');
    expect(apply()).toBeDisabled();
    slide(/Disk/, 2);
    await userEvent.click(apply());
    expect(onSubmit).toHaveBeenCalledWith({ cpu: 2, memory_gib: 6, disk_gib: 20 }, null);
  });

  it('sends the name of a named size', async () => {
    const onSubmit = open(OWN);
    slide(/Memory/, 3);
    await userEvent.click(apply());
    expect(onSubmit).toHaveBeenCalledWith('max', null);
  });

  it.each([['c2-m6-d10', '6 GB'], ['performance', '4 GB']] as const)(
    'starts a full disk on %s one step roomier, with the CPU and memory it has', (resource_tier, memory) => {
      open({ ...OWN, resource_tier, disk: LOW_DISK.disk });
      expect(slider(/Disk/)).toHaveAttribute('aria-valuetext', '20 GB');
      expect(slider(/Memory/)).toHaveAttribute('aria-valuetext', memory);
      expect(apply()).toBeEnabled();
    },
  );

  it('holds Apply on a size the plan does not include', () => {
    open(OWN, holdingOne(PRO));
    slide(/CPU/, 2);
    expect(apply()).toBeDisabled();
  });
});

describe('ChangeSpecDialog, the named sizes beside the machine', () => {
  const show = (target: object) => renderWithProviders(
    <ChangeSpecDialog target={{ ...LOW_DISK, spec: { cpu: 1, memory_gib: 2, disk_gib: 5 }, ...target }} onClose={() => {}} onSubmit={() => {}}
      busy={false} quota={ON_PLAN} provider={DAYTONA} />,
  );

  it('says how full the disk is', () => {
    show({});
    expect(screen.getByTestId('machine-stage')).toBeInTheDocument();
    expect(screen.getByText(/9\.6 GB of 10 GB used/)).toBeInTheDocument();
  });

  it("says the numbers of a size of the user's own, which no name here is", () => {
    show({ resource_tier: 'c1-m6-d5', disk: null, spec: { cpu: 1, memory_gib: 6, disk_gib: 5 } });
    expect(screen.getByRole('radiogroup', { name: 'Computer spec, now 1 vCPU · 6 GB · 5 GB' })).toBeInTheDocument();
  });
});
