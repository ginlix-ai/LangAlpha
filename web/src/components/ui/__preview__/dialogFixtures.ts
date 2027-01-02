/** Fixture data for the dialog gallery: long names, long lists, both alphabets. */
import type { Computer, ComputerMove, Workspace } from '@/types/api';

const NOW = '2026-12-30T08:00:00Z';
const LONG_NAME = 'Semiconductor supply chain and Taiwan 半导体供应链深度研究';

export const computer = (over: Partial<Computer> = {}): Computer => ({
  computer_id: 'c-1', user_id: 'u-1', kind: 'daytona', name: 'Research desk 研究主机', status: 'stopped',
  resource_tier: 'standard', is_always_on: false, is_primary: false, workspace_count: 8,
  root_dir: '/home/analyst/langalpha/research-desk', ssh: null, files_backup: true, provider_ref: 'ref-1',
  created_at: NOW, updated_at: NOW, last_activity_at: NOW,
  disk: { used_bytes: 4.6e9, total_bytes: 5.3e9, free_bytes: 0.7e9, measured_at: NOW, level: 'warning' },
  ...over,
});

const ssh = {
  host: 'research-workstation.internal.example.com', port: 22, username: 'analyst',
  fingerprint: 'SHA256:9mZqQ4w8yD0u4v3f8b2n1k7j6h5g4f3d2s1a0p9o8i7', tunnel: false, tunnel_connected: null, helper: false, os: 'linux',
} as NonNullable<Computer['ssh']>;

export const sshComputer = (over: Partial<Computer> = {}): Computer =>
  computer({ kind: 'ssh', name: 'Office workstation 办公室工作站', ssh, ...over });

export const windowsComputer = (over: Partial<Computer> = {}): Computer =>
  sshComputer({ name: 'Trading floor PC 交易室电脑', ssh: { ...ssh, os: 'windows', tunnel: true, tunnel_connected: false, helper: true }, ...over });

export const COMPUTERS: Computer[] = [
  computer({ computer_id: 'c-0', name: 'Primary 主电脑', is_primary: true, status: 'running', resource_tier: 'performance' }),
  computer(),
  computer({ computer_id: 'c-2', name: 'Backtests 回测', status: 'running', resource_tier: 'max' }),
  sshComputer({ computer_id: 'c-3', status: 'running' }),
];

export const WORKSPACES: Workspace[] = [
  LONG_NAME, 'China EV exports', '港股通资金流向跟踪', 'Rates and credit', 'Consumer staples Q4 previews',
  '新能源车产业链', 'Memory pricing', 'Quarterly letter',
].map((name, i) => ({
  workspace_id: `w-${i}`, name, is_home: false, computer_id: 'c-1', status: 'stopped', files_backed_up_at: NOW, created_at: NOW, updated_at: NOW,
}));

const GIB = 2 ** 30;
/** A whole computer's move, asked for from `source_computer_id`. */
export const computerMove = (over: Partial<ComputerMove> = {}): ComputerMove => ({
  move_id: 'm-1', source_computer_id: 'c-ready', target_computer_id: 'c-3', target_kind: null, target_name: null, target_tier: null,
  back: false, from_backup: false, phase: 'ready', done_count: 0, total_count: 8, error: null, backup_at: null, created_at: NOW, finished_at: null,
  report: {
    unsaved: Array.from({ length: 14 }, (_, i) => ({
      workspace_id: 'w-0', workspace: LONG_NAME, reason: 'too_large', size: 734003200,
      path: `filings-and-transcripts/2027/季度财报与电话会议/quarter-${i + 1}/advanced-packaging-capacity-model-final-v${i + 1}.xlsx`,
    })),
    unsaved_count: 14,
    packages: ['texlive-full', 'libreoffice', 'ffmpeg', 'postgresql-16', 'graphviz'],
    outside: ['/home/analyst/shared-data/tick-history', '/opt/research-tools', '/srv/notebooks'],
    left_out: ['node_modules', '.venv', '__pycache__', '.cache'],
    needs_bytes: 41 * GIB, has_bytes: 12 * GIB, backup_at: null,
  },
  ...over,
});

const usage = { bytes: 2e9, entries: 212, max_bytes: 1e10, pool_bytes: null, max_entries: 10000, max_file_bytes: 5e7 };
const space = (id: string, kind: 'personal' | 'team' | 'org', name: string | null, purpose: 'files' | 'knowledge' = 'files') => ({
  id, kind, name, folder: kind === 'personal' ? 'personal' : id, created_at: NOW, usage, change_seq: 1, trash_days: 30,
  manager: true, purpose, can_publish: purpose === 'knowledge', team_id: kind === 'team' ? id : null,
});
export const SPACES = [
  space('s-me', 'personal', null), space('s-org', 'org', 'Northwind Research 北风研究'),
  space('s-1', 'team', 'Global macro 全球宏观'), space('s-2', 'team', 'Technology'), space('s-3', 'team', '消费与医药'),
  space('k-org', 'org', 'Northwind Research 北风研究', 'knowledge'), space('k-1', 'team', 'Global macro 全球宏观', 'knowledge'),
];

export const driveFile = {
  id: 'e-1', path: 'Reports/2026/Q4 半导体供应链深度研究 final version for the investment committee.md',
  name: 'Q4 半导体供应链深度研究 final version for the investment committee.md', kind: 'file' as const, size: 48211, sha256: null,
  content_type: 'text/markdown', is_text: true, version: 7, created_at: NOW, modified_at: NOW, modified_by: null, deleted_at: null,
  memo: null, undo_until: null,
};
const folders = ['Reports', '研究笔记', 'Models', 'Earnings calls', 'Data', 'Archive', '周报', 'Client letters', 'Screens', 'Templates'].map((name, i) => ({
  ...driveFile, id: `f-${i}`, path: name, name, kind: 'folder' as const, size: null, version: null,
}));

/** A memo an order kept, changed in the Drive since. */
export const keptFile = {
  name: driveFile.name.replace(/\.[^.]+$/, '.md'), mime_type: 'text/markdown', size: 6144, sha256: 'a1', saved_at: NOW,
  source: 'drive' as const, path: driveFile.path, space_id: 's-me', entry_id: driveFile.id, seq: 3, memo: true,
};

/** What `driveFile` was published as, its title as long as one goes. */
export const publishedEntry = {
  root_entry_id: 'k-e-1', path: driveFile.name, kind: 'file' as const, memo: false,
  title: 'Q4 半导体供应链深度研究 final version for the investment committee, with the capacity model and the interview notes from the Taiwan and Korea trips',
  summary: 'Where capacity is tight, who has pricing power, and what would change our view. 哪些环节供应偏紧、谁有定价权，以及什么会改变我们的判断。',
  publisher_id: 'u-1', publisher_name: 'Alex', yours: true, may_change: true, seq: 7, published_at: NOW, first_published_at: NOW,
  source: { kind: 'drive' as const, space_id: 's-me', entry_id: driveFile.id, path: driveFile.path }, source_changed: true,
};

const TIERS = [
  { tier: 'standard', cpu: 1, memory_gib: 2, disk_gib: 5 },
  { tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 10 },
  { tier: 'max', cpu: 2, memory_gib: 8, disk_gib: 10 },
  { tier: 'xlarge', cpu: 4, memory_gib: 8, disk_gib: 20 },
];
/** A provider whose computers are sized by their owner, on dials. */
export const SIZED = {
  kind: 'e2b', is_default: false, allowed: true, tiers: TIERS,
  sizes: { cpu: [1, 2, 4], memory_gib: [2, 3, 4, 5, 6, 7, 8], disk_gib: [5, 10, 15, 20, 25, 30, 35, 40, 45, 50] },
};
export const CLOUD = { kind: 'daytona', is_default: true, allowed: true, tiers: TIERS };

/** First match answers; a request with none is refused, and warned about. */
const ANSWERS: [RegExp, unknown][] = [
  [/\/features$/, { features: ['drive', 'knowledge', 'bots', 'shared_workspaces', 'workspace_bots', 'group_chats', 'claude_code'].map((key) => ({ key, enabled: true, available: true })), packs: ['finance'] }],
  [/\/computers\/providers$/, { providers: [CLOUD, SIZED, { kind: 'ssh', is_default: false, allowed: true, tiers: [] }], runtimes: [] }],
  [/\/computers$/, { computers: COMPUTERS }],
  [/\/computers\/[^/]+\/move\/needs$/, { new_bytes: 4 * GIB, beside_bytes: 0.5 * GIB }],
  [/\/computers\/c-ready\/move$/, computerMove()],
  [/\/computers\/c-failed\/move$/, computerMove({
    source_computer_id: 'c-failed', phase: 'failed', report: null,
    error: { code: 'copy_failed', message: "The other computer stopped answering while files were copied. Nothing on this one changed. 复制文件时对方电脑停止响应，这台电脑上的内容没有变化。", workspace_name: LONG_NAME },
  })],
  [/\/computers\/[^/]+\/move$/, null],
  [/\/computers\/ssh\/key$/, { public_key: 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBvN0Jq8 research-desk' }],
  [/\/ssh\/pairings\/[^/]+$/, { state: 'waiting', machine: null, probe: null, error: null, expires_at: '2036-12-30T09:00:00Z' }],
  [/\/ssh\/pairings$/, { token: 'K7QX22MD', command: "echo 'url = \"https://app.example.com/api/v1/pair/K7QX22MD/setup.sh\"' | curl -fsSL -K - | sh", script_url: 'https://app.example.com/api/v1/pair/K7QX22MD', windows_command: "irm https://app.example.com/api/v1/pair/K7QX22MD/setup.ps1 | iex", expires_at: '2036-12-30T09:00:00Z', local_only: false }],
  [/\/workspaces\/quota$/, { performance: { used: 0, limit: -1 }, max: { used: 0, limit: -1 }, xlarge: { used: 0, limit: -1 }, always_on: null, computers: { used: 4, limit: 5 } }],
  [/\/workspaces\/home\/placement$/, { computer_id: 'c-0', computer_name: 'Primary 主电脑', computer_kind: 'daytona', unreachable: false, stand_in: null, handback_owed: false, handback: null, left_on_stand_in: null, move: null }],
  [/\/workspaces\/[^/]+\/move$/, { move: null }],
  [/\/workspaces$/, { workspaces: WORKSPACES, total: WORKSPACES.length, limit: 100, offset: 0 }],
  [/\/drive\/spaces$/, { spaces: SPACES }],
  [/\/drive\/[^/]+\/entries$/, { entries: folders, folder: null, next_cursor: null, change_seq: 1 }],
  [/\/drive\/[^/]+\/links$/, { links: {} }],
  [/\/knowledge\/published-as$/, { knowledge_bases: [] }],
  [/\/knowledge\/spaces$/, { spaces: SPACES.filter((s) => s.purpose === 'knowledge') }],
  [/\/knowledge\/suggest$/, { title: 'Semiconductor supply chain, Q4', summary: 'Where capacity is tight, who has pricing power, and what would change our view. 哪些环节供应偏紧、谁有定价权，以及什么会改变我们的判断。' }],
  [/\/bots\/suggest$/, { suggestions: ['Memory Watch', '存储价格助手', 'Spot Price Scout'].map((name, i) => ({ name, handle: ['memory-watch', 'cunchu', 'spot-scout'][i] })), settings: null }],
  [/\/bots\/options$/, { profiles: [{ name: 'general', tool_words: ['web', 'files', 'browser'], switches: ['connectors'] }, { name: 'finance', tool_words: ['web', 'market_data', 'filings'], switches: ['connectors'] }], default_profile: 'general', photo_upload: true, photo_max_bytes: 5e6, photo_types: ['image/png'] }],
  [/\/workspaces\/w-0\/members$/, {
    workspace_id: 'w-0', name: WORKSPACES[0].name, everyone: true, access_revision: 3, you: { role: 'manager', listed: true },
    members: [['u-1', 'Alex', 'manager'], ['u-2', 'Mia 林美雅', 'member'], ['u-3', 'Jordan', 'member']].map(([user_id, name, role]) => ({ user_id, name, email: `${user_id}@example.com`, role, active: true })),
  }],
  [/\/shared-workspaces$/, { workspaces: WORKSPACES.slice(0, 2).map((workspace) => ({ workspace, shared: { role: 'manager', member_count: 6, everyone: false } })), can_create: true }],
  [/\/(workspace-)?bots$/, { bots: [], may_make: { workspace_ids: ['w-0', 'w-1'] } }],
  [/\/claude-code\/sign-in$/, { authorize_url: 'https://example.com/', expires_at: new Date(Date.now() + 300_000).toISOString() }],
  [/\/claude-code\/setup$/, { state: 'ready', on: true, computers: [], saved_token_runs: true, cloud: true, too_small: [] }],
  [/\/users\/me\/preferences$/, {}],
  [/\/users\/me$/, { user: { user_id: 'u-1', name: 'Alex', email: 'alex@example.com', organization: { id: 'o-1', name: 'Northwind Research', role: 'member' } } }],
  [/\/oauth\/(codex|grok)\/status$/, { connected: false, relay_enabled: true }],
  [/\/users\/me\/api-keys$/, { providers: [] }],
  [/\/models$/, { models: {}, model_metadata: {} }],
  [/\/reports\/config$/, { enabled: true }],
  [/\/vault\/.*preview$/, { secrets: Array.from({ length: 24 }, (_, i) => ({ name: `RESEARCH_API_KEY_${i + 1}`, exists: i < 5 })), skipped: [{ line: 3, reason: 'no_name' }, { line: 9, reason: 'empty' }], remaining_slots: 10 }],
  [/\/vault\/secrets$/, { secrets: [] }],
  [/\/orders\/[^/]+\/files$/, { items: [{ space_id: 's-me', entry_id: driveFile.id, path: driveFile.path, seq: 12 }] }],
  [/\/orders\/[^/]+\/files\/a1$/, Array.from({ length: 40 }, (_, i) => `${i + 1}. Where capacity is tight, and who has pricing power. 哪些环节供应偏紧、谁有定价权。`).join(' ')],
  [/\/cli\/approvals$/, { approvals: [] }],
];

export function answer(url: URL): unknown {
  return ANSWERS.find(([path]) => path.test(url.pathname))?.[1];
}

/** What a POST is refused with, for the dialogs whose tallest state is a refusal. */
const REFUSALS: [RegExp, Record<string, unknown>][] = [
  [/\/computers\/c-busy\/move$/, {
    code: 'turn_active', message: 'busy', running: WORKSPACES.map(({ workspace_id, name }) => ({ thread_id: `t-${workspace_id}`, title: name })),
  }],
  [/\/computers\/c-1\/move$/, {
    code: 'target_unavailable', message: "Office workstation 办公室工作站 isn't answering, so nothing was moved. Check that it is on and online, then try again. 对方电脑没有响应，请确认已开机并联网后重试。",
  }],
  [/\/knowledge\/k-org\/publish$/, { type: 'source_moved', message: 'moved', current_path: driveFile.path }],
  [/\/workspaces\/w-full\/move$/, {
    code: 'backup_incomplete',
    message: "Nothing was moved. These files could not be backed up first. Move or delete them, then try again. 以下文件无法备份，请移动或删除后重试。",
    files: Array.from({ length: 20 }, (_, i) => ({
      path: `research/semiconductors/filings-and-transcripts/2027/季度财报与电话会议/quarter-${i + 1}/advanced-packaging-capacity-model-final-v${i + 1}.xlsx`,
      reason: 'too_large', size: 734003200,
    })),
  }],
];

export function refusal(url: URL): Record<string, unknown> | undefined {
  return REFUSALS.find(([path]) => path.test(url.pathname))?.[1];
}
