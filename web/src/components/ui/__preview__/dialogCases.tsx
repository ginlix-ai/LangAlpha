/* eslint-disable react-refresh/only-export-components -- dev-only list of rendered cases */
import { lazy, Suspense, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChatGPTComputer, SUBSCRIPTION_DIALOG_HEIGHT } from '@/pages/Settings/panels/modelAccess/ChatGPTComputer';
import { DeviceConnect } from '@/components/modelAccess/DeviceConnect';
import { ModalShell } from '@/components/ui/ModalShell';
import '@/pages/ChatAgent/components/computerCards.css';
import { ApiError } from '@/api/client';
import { refusalSaying } from '@/pages/ChatAgent/utils/api/refusal';
import type { Computer } from '@/types/api';
import { COMPUTERS, CLOUD, SIZED, SPACES, WORKSPACES, computer, computerMove, driveFile, keptFile, publishedEntry, sshComputer, windowsComputer } from './dialogFixtures';

const nothing = () => {};
const never = () => new Promise<never>(() => {});
const NOW = '2026-12-30T08:00:00Z';

function refused(status: number, detail: Record<string, unknown>) {
  return new ApiError('refused', 'ERR_BAD_REQUEST', { status, data: { detail }, headers: {} } as never);
}

const LONG_REFUSAL = "The machine answered, but its disk is full, so nothing could be set up there. Free some space in /home/analyst and try again. 磁盘已满，请先清理空间。";

const ReconnectDialog = lazy(() => import('@/pages/ChatAgent/components/ReconnectDialog'));
const ReinstallDialog = lazy(() => import('@/pages/ChatAgent/components/ReinstallDialog'));
const RemoveComputerDialog = lazy(() => import('@/pages/ChatAgent/components/RemoveComputerDialog'));
const MakePrimaryDialog = lazy(() => import('@/pages/ChatAgent/components/MakePrimaryDialog'));
const MoveWorkspaceDialog = lazy(() => import('@/pages/ChatAgent/components/MoveWorkspaceDialog'));
const MoveComputerDialog = lazy(() => import('@/pages/ChatAgent/components/MoveComputerDialog'));
const ChangeSpecDialog = lazy(() => import('@/pages/ChatAgent/components/ChangeSpecDialog'));
const CreateComputerDialog = lazy(() => import('@/pages/ChatAgent/components/CreateComputerDialog'));
const CreateWorkspaceModal = lazy(() => import('@/pages/ChatAgent/components/CreateWorkspaceModal'));
const KeepAwakeDialog = lazy(() => import('@/pages/ChatAgent/components/KeepAwakeDialog'));
const FilesBackupOffDialog = lazy(() => import('@/pages/ChatAgent/components/FilesBackupOffDialog'));
const DeleteConfirmModal = lazy(() => import('@/pages/ChatAgent/components/DeleteConfirmModal'));
const DuplicateWorkspaceDialog = lazy(() => import('@/pages/ChatAgent/components/DuplicateWorkspaceDialog'));
const RenameThreadModal = lazy(() => import('@/pages/ChatAgent/components/RenameThreadModal'));
const ThumbDownModal = lazy(() => import('@/pages/ChatAgent/components/ThumbDownModal'));
const ThumbDownSentDialog = lazy(() => import('@/pages/ChatAgent/components/ThumbDownSentDialog'));
const CreateBotDialog = lazy(() => import('@/pages/ChatAgent/components/bots/CreateBotDialog'));
const NewGroupChatDialog = lazy(() => import('@/pages/ChatAgent/components/groupChats/NewGroupChatDialog'));
const McpServerModal = lazy(async () => ({ default: (await import('@/pages/ChatAgent/components/mcp/McpServerModal')).McpServerModal }));
const McpImportModal = lazy(async () => ({ default: (await import('@/pages/ChatAgent/components/mcp/McpImportModal')).McpImportModal }));
const SkillUploadModal = lazy(async () => ({ default: (await import('@/pages/Plugins/components/SkillUploadModal')).SkillUploadModal }));
const ImportEnvDialog = lazy(async () => ({ default: (await import('@/pages/Plugins/components/secrets/ImportEnvDialog')).ImportEnvDialog }));
const LeaveForSignIn = lazy(async () => ({ default: (await import('@/pages/Plugins/components/LeaveForSignIn')).LeaveForSignIn }));
const ClaudeCodeTokenModal = lazy(async () => ({ default: (await import('@/components/modelAccess/ClaudeCodeToken')).ClaudeCodeTokenModal }));
const RemoveClaudeCodeTokenDialog = lazy(async () => ({ default: (await import('@/components/modelAccess/ClaudeCodeToken')).RemoveClaudeCodeTokenDialog }));
const ConsentDialog = lazy(async () => ({ default: (await import('@/components/modelAccess/ClaudeCodeConsentDialog')).ConsentDialog }));
const RemoveAccessDialog = lazy(async () => ({ default: (await import('@/components/modelAccess/RemoveAccessDialog')).RemoveAccessDialog }));
const PublishToKnowledgeDialog = lazy(() => import('@/components/knowledge/PublishToKnowledgeDialog'));
const WorkspaceRemovalDialog = lazy(async () => ({ default: (await import('@/components/sharedWorkspaces/WorkspaceRemovalDialog')).WorkspaceRemovalDialog }));
const VendorTermsDialog = lazy(() => import('@/components/VendorTerms/VendorTermsDialog'));
const ReportDialog = lazy(async () => ({ default: (await import('@/components/report/ReportDialog')).ReportDialog }));
const TradingAgreementDialog = lazy(async () => ({ default: (await import('@/components/trading/TradingAgreementDialog')).TradingAgreementDialog }));
const NameDialog = lazy(async () => ({ default: (await import('@/pages/Drive/components/DriveDialogs')).NameDialog }));
const PlaceDialog = lazy(async () => ({ default: (await import('@/pages/Drive/components/DriveDialogs')).PlaceDialog }));
const MemoMarkDialog = lazy(async () => ({ default: (await import('@/pages/Drive/components/MemoMarkDialog')).MemoMarkDialog }));
const SaveSharedCopy = lazy(() => import('@/pages/Drive/SaveSharedCopy'));
const AddPortfolioHoldingDialog = lazy(() => import('@/pages/Dashboard/components/AddPortfolioHoldingDialog'));
const AddWatchlistItemDialog = lazy(() => import('@/pages/Dashboard/components/AddWatchlistItemDialog'));
const KeptFileDialog = lazy(async () => ({ default: (await import('@/packs/finance/orderRationale/KeptFileDialog')).KeptFileDialog }));
const ConfirmDeleteDialog = lazy(() => import('@/pages/Automations/components/ConfirmDeleteDialog'));
const CliApprovalDialog = lazy(() => import('@/components/CliApproval/CliApprovalDialog'));

const failed = (over: Partial<Computer> = {}) => sshComputer({
  status: 'stopped',
  start_failure: { code: 'folder_marked', message: LONG_REFUSAL, owner: 'c-9', owner_unfinished: false, remedy: 'reinstall', at: NOW },
  ...over,
});

const removal = {
  computerId: 'c-1', name: 'Research desk 研究主机', workspaceCount: WORKSPACES.length, filesKeptIn: null, holdsOurKey: false,
  moveTargets: COMPUTERS.filter((c) => c.computer_id !== 'c-1'), onAddComputer: nothing, onClose: nothing, onConfirm: nothing, busy: false, error: null,
};

const approval = (request: Record<string, unknown>) => ({
  approval_id: 'a-1', created_at: NOW, expires_at: '2036-12-30T08:10:00Z', status: 'pending',
  requester: { kind: 'analyst', thread_id: 't-1', thread_title: WORKSPACES[0].name, workspace_id: 'w-0', workspace_name: WORKSPACES[0].name, computer_name: 'Research desk 研究主机' }, ...request,
}) as never;

const here = {
  ref: 's-me', space: SPACES[0], spaces: SPACES.slice(0, 5), bases: SPACES.slice(5), several: true, title: 'Drive', orgName: 'Northwind Research',
  manages: true, sharesAllowance: false, shared: false,
  allows: { change: true, trashView: true, clearRecord: false, switchSpace: true, keepsVersions: false },
} as never;

const feedback = {
  rating: 'thumbs_down', conversation_feedback_id: 'f-1', turn_index: 2, issue_categories: ['incorrect', 'incomplete', 'outdated'],
  comment: 'The gross margin in the table does not match the filing, and the second chart uses last year\'s segment names. 毛利率和财报对不上。',
  consent_human_review: true, review_status: null, created_at: NOW, report_id: 'r-1', reported_at: NOW,
  report_follow_ups: [{ note: 'It also happened on the next question.', at: NOW, id: 'n-1' }, { note: '附件里的表格也是错的。', at: NOW, id: 'n-2' }],
  report_status: 'sent',
};

const remoteServer = {
  name: 'filings', transport: 'http', url: 'https://mcp.example.com/v1/filings', headers: { Authorization: 'vault:FILINGS_KEY', 'X-Team': 'research' },
  description: 'Full text of company filings, by ticker and period', instruction: 'Use for anything quoted from a filing.', tool_exposure_mode: 'summary',
} as never;
const localServer = {
  name: 'rates', transport: 'stdio', command: 'uvx', args: ['rates-mcp==1.4.2', '--region', 'apac'], env: { RATES_KEY: 'vault:RATES_KEY', RATES_URL: 'https://rates.example.com' },
  description: 'Swap and government curves', instruction: 'Quote the curve date with every rate.', tool_exposure_mode: 'summary',
} as never;

const IMPORTED = ['filings', 'rates', 'notes', 'calendar', 'news_archive', 'broker_research'].map((name, i) => ({
  name, url: `https://${name}.example.com/mcp`,
  ...(i < 4 ? { status: 'created' } : { status: 'invalid', error: 'The address did not answer. Check it and try again. 地址没有响应，请检查后重试。' }),
}));

/** `kind`: what the no-scroll rule takes it for. A `viewer` shows something to read and may scroll. */
export interface DialogCase { id: string; kind: 'confirm' | 'form' | 'viewer'; render: () => ReactNode }

function ChatGPTSetup() {
  const { t } = useTranslation();
  return (
    <ModalShell labelId="chatgpt-title" title={t('setup:connectTitle', { provider: 'ChatGPT' })}
      fixedHeight={SUBSCRIPTION_DIALOG_HEIGHT} onClose={nothing}>
      <ChatGPTComputer onConnected={nothing}>
        <DeviceConnect provider="codex-oauth" onConnected={nothing} onCancel={nothing} />
      </ChatGPTComputer>
    </ModalShell>
  );
}

const CASES: Record<string, [DialogCase['kind'], () => ReactNode]> = {
  'chatgpt-setup': ['form', () => <ChatGPTSetup />],
  // Computers
  'reconnect-ssh': ['form', () => <ReconnectDialog computer={failed({ start_failure: { code: 'auth_failed', message: LONG_REFUSAL, remedy: 'reconnect', at: NOW } })} thisMacIs={null} onClose={nothing} onSubmit={nothing} busy={false} error={null} onAddInstead={nothing} />],
  'reconnect-windows': ['form', () => <ReconnectDialog computer={windowsComputer()} thisMacIs={null} onClose={nothing} onSubmit={nothing} busy={false} error={null} />],
  'reinstall': ['form', () => <ReinstallDialog computer={failed()} onClose={nothing} onSubmit={nothing} busy={false} error={null} />],
  'reinstall-new-folder': ['form', () => <ReinstallDialog computer={failed({ files_backup: false, start_failure: { code: 'root_dir', message: LONG_REFUSAL, remedy: 'reinstall', at: NOW } })} onClose={nothing} onSubmit={nothing} busy={false} error={refused(409, { code: 'folder_owned', message: LONG_REFUSAL })} />],
  'remove-computer': ['confirm', () => <RemoveComputerDialog {...removal} />],
  'remove-computer-ssh': ['confirm', () => <RemoveComputerDialog {...removal} filesKeptIn="/home/analyst/langalpha/research-desk" holdsOurKey error="Couldn't reach this computer to take the key out. Try again. 无法连接到这台电脑，请重试。" />],
  'remove-primary-computer': ['confirm', () => <RemoveComputerDialog {...removal} homeTargets={COMPUTERS.filter((c) => c.computer_id !== 'c-1')} homeFromBackup />],
  'remove-computer-delete': ['confirm', () => <RemoveComputerDialog {...removal} filesKeptIn="/home/analyst/langalpha/research-desk" holdsOurKey />],
  'remove-primary-own-machine': ['confirm', () => <RemoveComputerDialog {...removal} filesKeptIn="/home/analyst/langalpha/research-desk" holdsOurKey homeTargets={COMPUTERS.filter((c) => c.computer_id !== 'c-1')} homeFromBackup />],
  'remove-computer-running': ['confirm', () => <RemoveComputerDialog {...removal} error="Two chats are still running on this computer." running={[{ thread_id: 't-1', title: 'Memory pricing into 2027' }, { thread_id: 't-2', title: '新能源车出口数据核对' }]} />],
  'make-primary': ['confirm', () => <MakePrimaryDialog computer={sshComputer({ files_backup: false })} placement={undefined} onClose={nothing} onConfirm={nothing} busy={false} error={null} />],
  'move-workspace': ['form', () => <MoveWorkspaceDialog target={{ workspace_id: 'w-0', name: WORKSPACES[0].name, computer_id: 'c-1' }} onClose={nothing} />],
  'move-workspace-refused': ['form', () => <MoveWorkspaceDialog target={{ workspace_id: 'w-full', name: WORKSPACES[0].name, computer_id: 'c-1' }} onClose={nothing} />],
  'move-computer': ['form', () => <MoveComputerDialog computer={computer()} onClose={nothing} />],
  'move-computer-refused': ['form', () => <MoveComputerDialog computer={computer()} onClose={nothing} />],
  'move-computer-running': ['confirm', () => <MoveComputerDialog computer={computer({ computer_id: 'c-busy' })} onClose={nothing} />],
  'move-computer-report': ['confirm', () => <MoveComputerDialog computer={computer({ computer_id: 'c-ready', move: computerMove() })} onClose={nothing} />],
  'move-computer-failed': ['confirm', () => <MoveComputerDialog computer={computer({ computer_id: 'c-failed', move: computerMove({ source_computer_id: 'c-failed', phase: 'moving', report: null }) })} onClose={nothing} />],
  'move-computer-new': ['form', () => <CreateComputerDialog moving={{ title: 'Move Research desk 研究主机', computer: computer(), replaced: true, needsBytes: 12 * 2 ** 30 }} onClose={nothing} onSubmit={nothing} busy={false} error={LONG_REFUSAL} />],
  'change-spec': ['form', () => <ChangeSpecDialog target={computer({ status: 'running' })} onClose={nothing} onSubmit={nothing} busy={false} provider={CLOUD as never} />],
  'change-spec-refused': ['form', () => <ChangeSpecDialog target={computer({ status: 'running' })} onClose={nothing} onSubmit={nothing} busy={false} provider={CLOUD as never} error={{ message: LONG_REFUSAL }} />],
  'change-spec-plan': ['form', () => <ChangeSpecDialog target={computer({ status: 'running' })} onClose={nothing} onSubmit={nothing} busy={false} provider={CLOUD as never} quota={{ performance: { used: 0, limit: 1 }, max: { used: 0, limit: 0 }, xlarge: { used: 0, limit: 0 }, always_on: null }} error={{ message: LONG_REFUSAL }} />],
  'change-size': ['form', () => <ChangeSpecDialog target={computer({ status: 'running', kind: 'e2b' })} onClose={nothing} onSubmit={nothing} busy={false} provider={SIZED as never} computers={COMPUTERS} quota={{ performance: null, max: null, xlarge: null, always_on: null, computers: null, allowance: { vcpu: 8, memory_gib: 16, disk_gib: 100, can_grow: true, automatic_tier: 'max' } } as never} error={{ message: LONG_REFUSAL }} />],
  'change-size-untouched': ['form', () => <ChangeSpecDialog target={computer({ status: 'running', kind: 'e2b', disk: null })} onClose={nothing} onSubmit={nothing} busy={false} provider={SIZED as never} computers={COMPUTERS} quota={{ performance: null, max: null, xlarge: null, always_on: null, computers: null, allowance: { vcpu: 8, memory_gib: 16, disk_gib: 100, can_grow: true, automatic_tier: 'max' } } as never} />],
  'create-computer-size': ['form', () => <CreateComputerDialog onClose={nothing} onSubmit={nothing} busy={false} error={LONG_REFUSAL} initialPick="e2b" />],
  'create-computer-refused': ['form', () => <CreateComputerDialog onClose={nothing} onSubmit={nothing} busy={false} error={LONG_REFUSAL} />],
  'create-computer': ['form', () => <CreateComputerDialog onClose={nothing} onSubmit={nothing} busy={false} error={null} />],
  'create-computer-ssh': ['form', () => <CreateComputerDialog onClose={nothing} onSubmit={nothing} busy={false} error={null} initialPick="ssh" />],
  'keep-awake': ['confirm', () => <KeepAwakeDialog computerId="c-3" onClose={nothing} />],
  'files-backup-off': ['confirm', () => <FilesBackupOffDialog name="Office workstation 办公室工作站" onClose={nothing} onConfirm={nothing} />],
  // Workspaces and threads
  'create-workspace': ['form', () => <CreateWorkspaceModal isOpen onClose={nothing} onCreate={never} />],
  'delete-workspace': ['confirm', () => <DeleteConfirmModal isOpen workspaceName={WORKSPACES[0].name} onConfirm={nothing} onCancel={nothing} isDeleting={false} error="Couldn't delete it. Try again. 删除失败，请重试。" note="Its shared links stop working." ownMachine={{ folder: '/home/analyst/langalpha/semiconductor-supply-chain-and-taiwan', computer: 'Office workstation 办公室工作站' }} deleteFiles={false} onDeleteFilesChange={nothing} />],
  'duplicate-workspace': ['confirm', () => <DuplicateWorkspaceDialog target={{ name: WORKSPACES[0].name }} onClose={nothing} onConfirm={nothing} busy={false} />],
  'leave-shared-workspace': ['confirm', () => <WorkspaceRemovalDialog action="leave" workspaceId="w-0" workspaceName={WORKSPACES[0].name} onClose={nothing} onRemoved={nothing} onAddPeople={nothing} />],
  'rename-thread': ['form', () => <RenameThreadModal isOpen currentTitle={WORKSPACES[0].name} onConfirm={nothing} onCancel={nothing} isRenaming={false} error="Couldn't rename it. Try again." />],
  'thumb-down': ['form', () => <ThumbDownModal isOpen onSubmit={nothing} onCancel={nothing} />],
  'thumb-down-sent': ['form', () => <ThumbDownSentDialog feedback={feedback} onClose={nothing} onFollowUp={(async () => feedback) as never} onWithdrawn={nothing} />],
  'thumb-down-sent-refused': ['form', () => <ThumbDownSentDialog feedback={feedback} onClose={nothing} onFollowUp={async () => ({ status: 'rate_limited', retryAfter: 1800 })} onWithdrawn={nothing} />],
  'report-refused': ['form', () => <ReportDialog open onOpenChange={nothing} subject={{ event: 'feedback', source: 'menu', threadId: 't-1' } as never} />],
  'report': ['form', () => <ReportDialog open onOpenChange={nothing} subject={{ event: 'feedback', source: 'menu', threadId: 't-1' } as never} />],
  'new-group-chat': ['form', () => <NewGroupChatDialog open workspaceId="w-0" workspaceName={WORKSPACES[0].name} onClose={nothing} onCreated={nothing} />],
  // Bots
  'create-bot-named': ['form', () => <CreateBotDialog open onOpenChange={nothing} />],
  'create-bot-name-options': ['form', () => <CreateBotDialog open onOpenChange={nothing} />],
  'create-bot-shared': ['form', () => <CreateBotDialog open onOpenChange={nothing} workspaceId="w-0" />],
  'create-bot': ['form', () => <CreateBotDialog open onOpenChange={nothing} />],
  // Plugins and secrets
  'mcp-server-add': ['form', () => <McpServerModal onClose={nothing} onSubmit={never} onDiscover={never} onProbe={never} />],
  'mcp-server-remote': ['form', () => <McpServerModal prefill={remoteServer} onClose={nothing} onSubmit={never} onDiscover={never} onProbe={never} said={{ refusal: refusalSaying(LONG_REFUSAL) }} />],
  'mcp-server-local': ['form', () => <McpServerModal prefill={localServer} onClose={nothing} onSubmit={never} onDiscover={never} onProbe={never} />],
  'mcp-import': ['form', () => <McpImportModal onClose={nothing} onImport={never} initialText={JSON.stringify({ mcpServers: { filings: { url: 'https://mcp.example.com/v1/filings' }, rates: { command: 'uvx', args: ['rates-mcp==1.4.2'], env: { RATES_KEY: 'abc' } }, notes: { url: 'https://notes.example.com/mcp' } } }, null, 2)} />],
  'mcp-import-result': ['form', () => <McpImportModal onClose={nothing} onEnable={never} onSignIn={nothing} onFix={nothing} initialText={JSON.stringify({ mcpServers: Object.fromEntries(IMPORTED.map((r) => [r.name, { url: r.url }])) })} onImport={async () => ({ results: IMPORTED, created: 4, secrets_created: ['FILINGS_KEY', 'RATES_KEY'], config_version: 2 }) as never} />],
  'skill-upload': ['form', () => <SkillUploadModal onClose={nothing} onUpload={never} />],
  'import-env': ['form', () => <ImportEnvDialog onImported={nothing} onClose={nothing} />],
  'import-env-preview': ['form', () => <ImportEnvDialog onImported={nothing} onClose={nothing} />],
  'leave-for-sign-in': ['confirm', () => <LeaveForSignIn request={{ name: 'brokerage', label: 'Example Brokerage', url: 'https://mcp.brokerage.example.com', vendor: null } as never} pending={false} onConfirm={nothing} onCancel={nothing} />],
  // Models
  'claude-code-token': ['form', () => <ClaudeCodeTokenModal target={{ kind: 'saved' }} action={'add' as never} onClose={nothing} />],
  'claude-code-token-remove': ['confirm', () => <RemoveClaudeCodeTokenDialog onClose={nothing} />],
  'claude-code-consent': ['confirm', () => <ConsentDialog onConfirm={nothing} onClose={nothing} />],
  'remove-access': ['confirm', () => <RemoveAccessDialog provider={{ provider: 'openai', display_name: 'OpenAI', access_type: 'api_key', masked_key: 'sk-...4f2a' }} name="OpenAI" onClose={nothing} />],
  // Drive and knowledge
  'drive-new-folder': ['form', () => <NameDialog ask={{ kind: 'folder', dir: '' }} onClose={nothing} onSubmit={never} />],
  'drive-move': ['form', () => <PlaceDialog here={here} ask={{ mode: 'move', entry: driveFile }} onClose={nothing} onSubmit={never} />],
  'drive-memo': ['form', () => <MemoMarkDialog ask={{ kind: 'mark', entry: driveFile }} onClose={nothing} onSubmit={never} />],
  'save-shared-copy': ['form', () => <SaveSharedCopy code="abc" name={driveFile.name} onClose={nothing} onOpen={nothing} />],
  'publish-to-knowledge': ['form', () => <PublishToKnowledgeDialog target={{ kind: 'drive', space: 'personal', path: driveFile.path, entryId: 'e-1', name: driveFile.name, entryKind: 'file' }} onClose={nothing} />],
  'publish-update-refused': ['form', () => <PublishToKnowledgeDialog update={{ space: 'k-org', entry: publishedEntry }} onClose={nothing} />],
  'publish-from-base': ['form', () => <PublishToKnowledgeDialog into="k-org" onClose={nothing} />],
  'publish-from-base-form': ['form', () => <PublishToKnowledgeDialog into="k-org" onClose={nothing} />],
  // The rest
  'vendor-terms': ['confirm', () => <VendorTermsDialog terms={{ vendor: 'firecrawl', name: 'Firecrawl', terms_url: 'https://example.com/terms', requested_at: NOW }} onAccept={nothing} onDismiss={nothing} />],
  'trading-plan': ['confirm', () => <TradingAgreementDialog level="plan_first" pending={false} outdated={false} onAgree={nothing} onCancel={nothing} />],
  'trading-autonomous': ['confirm', () => <TradingAgreementDialog level="autonomous" pending={false} outdated onAgree={nothing} onCancel={nothing} />],
  'kept-file': ['viewer', () => <KeptFileDialog kept={{ by: { kind: 'order', id: 'o-1' }, file: keptFile }} onClose={nothing} />],
  'portfolio-holding': ['form', () => <AddPortfolioHoldingDialog open onClose={nothing} onAdd={never} />],
  'watchlist-item': ['form', () => <AddWatchlistItemDialog open onClose={nothing} onAdd={never} />],
  'delete-automation': ['confirm', () => <ConfirmDeleteDialog open onOpenChange={nothing} onConfirm={nothing} automationName={WORKSPACES[0].name} loading={false} />],
  'approve-computer-remove': ['confirm', () => <CliApprovalDialog approval={approval({ action: 'computer_remove', target: { id: 'c-1', name: 'Research desk 研究主机' }, details: { remove_key: true, delete_files: true, delete_workspaces: WORKSPACES.map((w) => w.workspace_id), delete_workspace_names: WORKSPACES.map((w) => w.name) } })} onAnswer={nothing as never} more={2} now={Date.parse(NOW)} onDismiss={nothing} />],
};

export const DIALOG_CASES: DialogCase[] = Object.entries(CASES).map(([id, [kind, render]]) => ({
  id, kind, render: () => <Suspense fallback={null}>{render()}</Suspense>,
}));
