/* eslint-disable react-refresh/only-export-components -- entry file, not a module */
import { StrictMode, useEffect, type CSSProperties } from 'react';
import { createRoot } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import i18n, { initI18n, loadCopy } from '@/i18n';
import { switchLocale } from '@/lib/locale';
import { ThemeProvider, useTheme } from '@/contexts/ThemeContext';
import '@/index.css';
import type { Computer, ComputerProviderOption } from '@/types/api';
import ChangeSpecDialog from '../../ChangeSpecDialog';
import CreateComputerDialog from '../../CreateComputerDialog';
import { ArtFrame } from '../ArtFrame';
import { MachineArt } from '../MachineArt';
import type { MachineState } from '../machine';
import { ComputerSpecRows, MachineFrame } from '../../computerParts';
import '../../computerCards.css';

/**
 * Dev-only harness for the machine drawings and the size pickers: the REAL
 * components over fixtures. Open /computers-preview.html on the dev server.
 *   ?view=art|sizes|own|rail|spec|create&theme=dark, and with create or spec, error=<a refusal>
 *   &v2=1 offers Daytona's second platform in place of the first, &sizes=0 E2B's names alone
 *   &row=interrupted|custom is a computer whose change to Large died, or one of the user's own size
 */
const params = new URLSearchParams(window.location.search);
const theme = params.get('theme') === 'dark' ? 'dark' : 'light';
const view = params.get('view') ?? 'art';
const locale = params.get('locale') === 'zh-CN' ? 'zh-CN' : 'en-US';
document.documentElement.dataset.cardStyle = params.get('style') ?? 'balanced';
const noop = () => undefined;

const E2B = {
  kind: 'e2b', label: 'E2B', default_name: 'Cloud computer',
  tiers: [
    { tier: 'standard', cpu: 1, memory_gib: 2, disk_gib: 5 },
    { tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 10 },
    { tier: 'max', cpu: 2, memory_gib: 8, disk_gib: 10 },
    { tier: 'xlarge', cpu: 4, memory_gib: 8, disk_gib: 50 },
  ],
  ...(params.get('sizes') === '0' ? {} : { sizes: { cpu: [1, 2, 4], memory_gib: [2, 3, 4, 5, 6, 7, 8], disk_gib: [5, 10, 15, 20, 25, 30, 35, 40, 45, 50] } }),
} as unknown as ComputerProviderOption;

const DAYTONA = { ...E2B, kind: 'daytona', label: 'Daytona', tiers: E2B.tiers?.slice(0, 3), sizes: undefined } as ComputerProviderOption;

/** Daytona's second platform: larger, with nothing to build for a size. */
const DAYTONA_V2 = {
  ...E2B, kind: 'daytona_v2', label: 'Daytona', keeps_disk_on_resize: true,
  tiers: [...(E2B.tiers?.slice(0, 3) ?? []), { tier: 'xlarge', cpu: 4, memory_gib: 8, disk_gib: 20 }],
  sizes: { cpu: [1, 2, 4, 6, 8, 12, 16], memory_gib: [2, 4, 6, 8, 12, 16, 24, 32], disk_gib: [5, 10, 20, 30, 50, 100, 200] },
} as ComputerProviderOption;

const SSH = { kind: 'ssh', label: 'SSH', default_name: 'My machine', tiers: [] } as unknown as ComputerProviderOption;

const GB = 1024 ** 3;
const COMPUTER = {
  computer_id: 'c1', name: 'Research box', kind: params.get('v2') === '1' ? 'daytona_v2' : 'e2b', resource_tier: 'performance', spec: { cpu: 2, memory_gib: 4, disk_gib: 10 }, status: 'running', is_primary: true, workspace_count: 4,
  disk: { used_bytes: 7.4 * GB, total_bytes: 10 * GB, free_bytes: 2.6 * GB, level: 'notice' },
  ...(params.get('row') === 'interrupted' && {
    resource_tier: 'max', spec: { cpu: 2, memory_gib: 8, disk_gib: 10 },
    spec_change: { from_tier: 'performance', target_tier: 'max', state: 'failed', error: { code: 'interrupted', message: '', files: [] }, started_at: '2026-12-30T00:00:00Z' },
  }),
  ...(params.get('row') === 'custom' && { resource_tier: 'c2-m6-d15', spec: { cpu: 2, memory_gib: 6, disk_gib: 15 } }),
} as unknown as Computer;

const cap = (limit: number, used = 0) => ({ limit, used });
const allow = params.get('allow');
const v2 = params.get('v2') === '1';
const limited = params.get('plan') === 'limited';
const QUOTA = {
  performance: cap(1), max: cap(limited ? 0 : 1), xlarge: cap(limited ? 0 : 1), always_on: cap(0), computers: cap(3, 1),
  running_cost: {
    rates: {
      e2b: { per_vcpu: 50.4, per_memory_gib: 16.2, per_disk_gib: 0, free_disk_gib: 0 },
      daytona: { per_vcpu: 50.4, per_memory_gib: 16.2, per_disk_gib: 0.108, free_disk_gib: 5 },
      daytona_v2: { per_vcpu: 57.96, per_memory_gib: 18.63, per_disk_gib: 0.124, free_disk_gib: 0, idle_per_hour: 24, usual_per_hour: params.get('usual') === '1' ? 31 : null },
    },
    charged: params.get('charged') === '1',
    monthly_hours: params.get('hours') === 'others' ? 1.8 : 24.2,
    hours_basis: params.get('hours') === 'others' ? 'others' as const : 'own' as const,
  },
  // ?allow=fits|left|full|size|large: a user whose computers are held to totals.
  ...(allow ? {
    performance: null, max: null, xlarge: null, computers: null,
    allowance: allow === 'size'
      ? { vcpu: 1, memory_gib: 2, disk_gib: 5, can_grow: true, automatic_tier: 'standard' as const }
      : allow === 'large'
      ? { vcpu: 32, memory_gib: 64, disk_gib: 400, can_grow: false, automatic_tier: 'xlarge' as const }
      : { vcpu: 8, memory_gib: 16, disk_gib: 100, can_grow: true, automatic_tier: 'max' as const },
  } : {}),
};
const HELD = allow === 'size' ? [] : allow ? [
  COMPUTER,
  { ...COMPUTER, computer_id: 'c2', name: 'Backtest', is_primary: false, status: 'stopped', spec: allow === 'full' ? { cpu: 8, memory_gib: 16, disk_gib: 20 } : { cpu: allow === 'left' ? 4 : 1, memory_gib: 6, disk_gib: 15 } },
] : [COMPUTER];

window.fetch = async (input) => {
  const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
  const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
  if (url.includes('/computers/providers')) return json({ providers: [E2B, v2 ? DAYTONA_V2 : DAYTONA, SSH], tunnels: true, windows: true });
  if (url.includes('/quota')) return json(QUOTA);
  if (/\/computers(\?|$)/.test(url)) return json({ computers: params.get('primary') === '0' ? [] : HELD, total: 1 });
  return json({ detail: 'preview' }, 503);
};

function Art() {
  const arts = [
    ['standard', 'on'], ['performance', 'on'], ['max', 'prep'], ['xlarge', 'off'],
  ] as const;
  const own = ['macbook', 'macMini', 'macStudio', 'imac', 'windows', 'linux'] as const;
  return (
    <div style={{ padding: 24, display: 'grid', gap: 16, gridTemplateColumns: 'repeat(4, 300px)' }}>
      {arts.map(([tier, state]) => (
        <div key={tier} className="computer-card is-active" style={{ flex: 'none' }}>
          <ArtFrame tl={tier} tr="E2B"><MachineArt art="cloud" tier={tier} state={state} brand="E2B" label={tier} /></ArtFrame>
        </div>
      ))}
      {own.map((art) => (
        <div key={art} className="computer-card is-active" style={{ flex: 'none' }}>
          <ArtFrame tl={art}><MachineArt art={art} state="on" label={art} /></ArtFrame>
        </div>
      ))}
    </div>
  );
}

/** One machine at each step up to the largest size on offer. */
function Sizes() {
  const steps = [[1, 2, 5], [2, 4, 10], [4, 8, 20], [8, 8, 50], [8, 16, 100], [12, 24, 100], [16, 32, 200], [16, 2, 5]] as const;
  return (
    <div style={{ padding: 24, display: 'grid', gap: 16, gridTemplateColumns: 'repeat(4, 300px)' }}>
      {steps.map(([cpu, memory_gib, disk_gib]) => (
        <div key={`${cpu}-${memory_gib}-${disk_gib}`} className="computer-card is-active" style={{ flex: 'none' }}>
          <ArtFrame tl={`${cpu} vCPU`} tr={`${memory_gib} GB · ${disk_gib} GB`}>
            <MachineArt art="cloud" state="on" brand="Daytona" label={`${cpu} vCPU`} spec={{ cpu, memory_gib, disk_gib }} />
          </ArtFrame>
        </div>
      ))}
    </div>
  );
}

/** Every machine the user can bring, in each state its light and screen take. */
function Own() {
  const own = [
    ['macbook', 'MacBook Pro'], ['imac', 'iMac'], ['macMini', 'Mac mini'], ['macStudio', 'Mac Studio'], ['windows', 'Windows'], ['linux', 'Linux'],
  ] as const;
  const states = (params.get('states') ?? 'on').split(',') as MachineState[];
  return (
    <div style={{ padding: 24, display: 'grid', gap: 16, gridTemplateColumns: `repeat(${params.get('cols') ?? 3}, 300px)` }}>
      {states.flatMap((state) => own.map(([art, name]) => (
        <div key={art + state} className="computer-card is-active" style={{ flex: 'none' }}>
          <ArtFrame tl={name}><MachineArt art={art} state={state} label={name} /></ArtFrame>
        </div>
      )))}
    </div>
  );
}

function Rail() {
  const base = { ...COMPUTER, is_primary: false };
  const list = [
    COMPUTER,
    { ...base, name: 'Backtests', resource_tier: 'xlarge', spec: { cpu: 4, memory_gib: 8, disk_gib: 50 }, disk: { ...COMPUTER.disk, used_bytes: 33 * GB, total_bytes: 50 * GB } },
    { ...base, name: 'News watcher', resource_tier: 'standard', status: 'stopped', spec: { cpu: 1, memory_gib: 3, disk_gib: 15 }, disk: null },
    ...[
      ['MacBook Pro', { model: 'MacBook Pro', os: 'Darwin', distro: 'macOS 27.1', cpu: 'Apple M5 Pro', cores: 14, memory_bytes: 48 * GB }],
      ['Office PC', { os: 'Linux', distro: 'Windows (Ubuntu 24.04 LTS)', cpu: 'Intel Core Ultra 7', cores: 16, memory_bytes: 32 * GB }],
      ['Lab', { os: 'Linux', distro: 'Ubuntu 24.04 LTS', cpu: 'AMD Ryzen 9', cores: 32, memory_bytes: 128 * GB }],
    ].map(([name, ssh]) => ({ ...base, name, kind: 'ssh', spec: undefined, disk: null, ssh: { host: 'h', port: 22, username: 'u', tunnel: true, tunnel_connected: true, helper: true, ...(ssh as object) } })),
  ] as unknown as Computer[];
  const shown = params.get('only') === 'mix' ? [list[0], ...list.slice(3)] : list.slice(0, 3);
  return (
    <div style={{ '--computer-card-w': '300px', padding: 24, display: 'flex', gap: 16 } as CSSProperties}>
      {shown.map((c, i) => (
        <article key={c.name} className="computer-card is-active">
          <MachineFrame computer={c} index={i + 1} thisMac={null} />
          <div className="computer-card-body">
            <div className="computer-card-name">{c.name}</div>
            <ComputerSpecRows computer={c} onChangeSpec={noop} />
          </div>
        </article>
      ))}
      {params.get('only') === 'mix' ? (['macbook', 'imac', 'macStudio', 'windows', 'linux'] as const).map((art) => (
        <div key={art} className="computer-summary"><MachineArt art={art} state="on" label={art} /></div>
      )) : <div className="computer-summary" style={{ alignSelf: 'flex-start' }}>
        <MachineArt art="cloud" state="on" brand="E2B" label="x" spec={{ cpu: 4, memory_gib: 8, disk_gib: 50 }} />
        <div><h2>Backtests</h2></div>
      </div>}
    </div>
  );
}

const error = params.get('error');
const FILES = Array.from({ length: 9 }, (_, i) => ({ path: `/home/user/workspaces/research/data/minute-bars-${i}.parquet`, reason: 'too_large' as const }));

function App() {
  const { setTheme } = useTheme();
  useEffect(() => setTheme(theme), [setTheme]);
  if (view === 'spec') return <ChangeSpecDialog target={COMPUTER} onClose={noop} onSubmit={noop} busy={false} provider={v2 ? DAYTONA_V2 : E2B} quota={QUOTA} computers={HELD} error={error ? { message: error, files: params.get('files') ? FILES : undefined } : undefined} />;
  if (view === 'create') return <CreateComputerDialog onClose={noop} onSubmit={noop} busy={false} error={error} nameError={params.get('nameError')} />;
  if (view === 'rail') return <Rail />;
  if (view === 'sizes') return <Sizes />;
  if (view === 'own') return <Own />;
  return <Art />;
}

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
void initI18n()
  .then(() => switchLocale(i18n, locale))
  .then(() => loadCopy(['computers', 'settings']))
  .then(() =>
    createRoot(document.getElementById('root')!).render(
      <StrictMode>
        <MemoryRouter>
          <QueryClientProvider client={client}>
            <ThemeProvider><App /></ThemeProvider>
          </QueryClientProvider>
        </MemoryRouter>
      </StrictMode>,
    ),
  );
