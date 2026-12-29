import { useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Pencil, Plus, Zap } from 'lucide-react';
import { AnimatePresence } from '@/lib/framer';
import { queryKeys } from '@/lib/queryKeys';
import { invalidateMcpFanout } from '@/hooks/mcpFanout';
import {
  useMcpCatalog,
  useWorkspaceMcpServers,
  useAddWorkspaceMcpServer,
  useUpdateWorkspaceMcpServer,
  useDiscoverWorkspaceMcpServer,
  useImportWorkspaceMcpServers,
} from '@/hooks/useMcpServers';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { OverlayPortal } from '@/components/ui/overlay-portal';
import { toast } from '@/components/ui/use-toast';
import { HeaderButton, KebabTrigger, ListSkeleton, TagBadge } from '@/components/mcp/McpPrimitives';
import { LoadFailed } from '@/pages/Plugins/components/LoadFailed';
import { connectRequestFor } from '@/pages/Plugins/hooks/useMcpOauthActions';
import { runBulk } from '@/pages/Plugins/utils/bulkRun';
import { detailHref } from '@/pages/Plugins/utils/detailParam';
import { secretSetupHref } from '@/pages/Plugins/utils/secretParam';
import {
  formatApiErrorDetail,
  probeMcpServer,
  refreshWorkspace,
  setWorkspaceMcpServerEnabled,
  type EffectiveServer,
  type McpServerInput,
} from '../../utils/api';
import { toastConnectorAdded } from '../mcp/mcpAddedToast';
import { McpImportModal } from '../mcp/McpImportModal';
import { McpServerModal } from '../mcp/McpServerModal';
import {
  checkingNoteKey,
  isHostDiscovered,
  needsDiscoveryProbe,
  showsWorkspaceDetail,
} from '../mcp/mcpState';
import { isOauthBroken } from '../mcp/oauthState';
import { useMcpServerList } from '../mcp/useMcpServerList';
import { connectorGroups } from './connectorGroups';
import { SettingList, type SettingItem } from './SettingList';
import { TabToolbar } from './TabToolbar';

/**
 * Which of the account's connectors this workspace uses.
 *
 * Connectors live on the account and are selected per workspace: one added
 * here is on here only, an edit changes it everywhere it is on, and a switch is
 * this workspace's alone. Removing one and the rest of its settings are its own
 * page's, on Plugins, which its name opens. A connector that is saved, switched
 * on or repaired only by its sign-in starts that sign-in from here, since that
 * is where the user asked for it. The vendor's round trip lands on /plugins.
 *
 * A connector just added is checked while the user watches: its row probes it
 * once the computer is up, and says so until there is an answer.
 */
export function ConnectorsTab({
  workspaceId,
  workspaceName,
  onClose,
  onCovered,
}: {
  workspaceId: string;
  workspaceName: string;
  onClose: () => void;
  /** Another dialog is open over the window this is in, or no longer is. */
  onCovered: (covered: boolean) => void;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [query, setQuery] = useState('');

  const { data, isLoading, error, refetch } = useWorkspaceMcpServers(workspaceId);
  const addMutation = useAddWorkspaceMcpServer(workspaceId);
  const updateMutation = useUpdateWorkspaceMcpServer(workspaceId);
  const discoverMutation = useDiscoverWorkspaceMcpServer(workspaceId);
  const importMutation = useImportWorkspaceMcpServers(workspaceId);
  const refresh = useMutation({
    mutationFn: () => refreshWorkspace(workspaceId),
    onSuccess: () => {
      invalidateMcpFanout(queryClient);
      void queryClient.invalidateQueries({ queryKey: queryKeys.computers.all });
    },
  });

  // The cap counts every connector on the account, including the ones switched
  // off account-wide that this workspace's list leaves out.
  const { data: catalog } = useMcpCatalog();
  const atCap =
    catalog && catalog.servers.length >= catalog.max_servers
      ? t('mcp:list.atCap', { max: catalog.max_servers })
      : undefined;
  // The account's row knows what the user last granted.
  const connectFor = (server: EffectiveServer) =>
    connectRequestFor(catalog?.servers.find((s) => s.name === server.name) ?? server);

  const { oauth, openAdd, openEdit, toggle, modal, importer } = useMcpServerList<EffectiveServer>({
    create: addMutation.mutateAsync,
    update: updateMutation.mutateAsync,
    toggle: ({ name, enabled }) => setWorkspaceMcpServerEnabled(workspaceId, name, enabled),
    onToggleError: (err) => failed([err]),
    onSaveWarnings: (warnings) =>
      toast({ title: t('mcp:tab.savedWithWarnings'), description: warnings.join('\n') }),
    // No Open here: the new row lands in this same list, in view.
    onCreated: ({ name, toolCount }) => toastConnectorAdded({ name, toolCount, t }),
    // A sign-in lands as the same save would have: an add switched on here
    // only, an edit with the switch it already had.
    pendingFor: (server, editing) =>
      editing
        ? { kind: 'server_edit', name: editing.name, server, workspaceId, expectedUrl: editing.url }
        : { kind: 'workspace_server', workspaceId, server },
    connectFor,
  });

  const covered = !!modal || !!importer;
  useEffect(() => {
    onCovered(covered);
    return () => onCovered(false);
  }, [covered, onCovered]);

  const servers = data?.servers ?? [];
  const sandboxRunning = data?.sandbox_running ?? false;
  const sandboxWarming = data?.sandbox_warming ?? false;

  const [checking, setChecking] = useState<ReadonlySet<string>>(new Set());
  const discover = discoverMutation.mutateAsync;
  const check = useCallback(
    async (name: string) => {
      setChecking((now) => new Set(now).add(name));
      try {
        await discover(name);
      } catch {
        // A check that reached the server reports its failure as the row's
        // status on the next read. One that never got there leaves the row
        // unchecked, which the list's own poll stops waiting for.
      } finally {
        setChecking((now) => new Set([...now].filter((n) => n !== name)));
      }
    },
    [discover],
  );

  // Once each per opening, over exactly the rows the list's poll waits on.
  const probed = useRef<Set<string>>(new Set());
  const rows = data?.servers;
  useEffect(() => {
    if (!sandboxRunning || !rows) return;
    for (const server of rows) {
      if (!needsDiscoveryProbe(server) || probed.current.has(server.name)) continue;
      probed.current.add(server.name);
      void check(server.name);
    }
  }, [rows, sandboxRunning, check]);

  function failed(errors: unknown[]) {
    toast({
      variant: 'destructive',
      title: t('plugins:workspaceSettings.connectorsFailed', { count: errors.length }),
      description: formatApiErrorDetail(errors[0], t),
    });
  }

  async function settle() {
    invalidateMcpFanout(queryClient);
    await queryClient.refetchQueries(
      { queryKey: queryKeys.mcp.workspace(workspaceId), exact: true },
      { cancelRefetch: false },
    );
  }

  async function setEnabled(items: SettingItem[], enabled: boolean) {
    const [only] = items;
    const server = items.length === 1 ? servers.find((s) => s.name === only.name) : undefined;
    if (server) {
      // On its own, a refusal for want of a sign-in offers that sign-in.
      await toggle(server, enabled);
    } else {
      const result = await runBulk(items, (item) =>
        setWorkspaceMcpServerEnabled(workspaceId, item.name, enabled),
      );
      if (result.failed.length > 0) failed(result.failed.map((f) => f.error));
    }
    await settle();
  }

  function leaveFor(href: string) {
    onClose();
    void navigate(href);
  }

  function itemFor(server: EffectiveServer): SettingItem {
    const account = server.origin === 'user';
    const locked = server.disabled_scope === 'user';
    const signIn = server.enabled && isOauthBroken(server.oauth_status);
    const detail = showsWorkspaceDetail(server);
    const noteKey = checkingNoteKey(server, {
      checking: checking.has(server.name),
      sandboxRunning,
      sandboxWarming,
    });
    // A broker's row is one its own page manages, so it opens there.
    const kind = account && !server.editable ? 'brokerage' : 'server';
    return {
      key: server.name,
      name: server.name,
      description: server.description,
      enabled: server.enabled,
      locked,
      onOpen:
        server.origin === 'org'
          ? undefined
          : () => leaveFor(detailHref({ kind, name: server.name, workspaceId: null })),
      tags: locked && <TagBadge soft>{t('mcp:row.userDisabled')}</TagBadge>,
      note: noteKey && t(noteKey),
      trouble: detail && server.status === 'error' ? server.error : null,
      action: signIn ? (
        <HeaderButton
          className="wss-attention"
          disabled={oauth.connectingName === server.name}
          // The organization's own sign-in starts from its section on Plugins.
          onClick={() =>
            server.origin === 'org' ? leaveFor('/plugins?tab=mcp') : oauth.connect(connectFor(server))
          }
        >
          {t('plugins:workspaceSettings.signIn')}
        </HeaderButton>
      ) : (
        detail &&
        server.status === 'needs_secret' &&
        server.missing_secrets.map((secret) => (
          <HeaderButton
            key={secret}
            className="wss-attention"
            onClick={() => leaveFor(secretSetupHref(secret))}
          >
            {t('mcp:row.setupSecret', { name: secret })}
          </HeaderButton>
        ))
      ),
      menu: account && server.editable && (
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <KebabTrigger aria-label={t('mcp:row.actionsAria', { name: server.name })} />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem onSelect={() => openEdit(server)}>
              <Pencil className="h-3.5 w-3.5 mr-2" />
              {t('mcp:row.edit')}
            </DropdownMenuItem>
            {/* A signed-in connector is checked from the account, and the
                server refuses to check one from here. */}
            <DropdownMenuItem
              disabled={!server.enabled || !sandboxRunning || isHostDiscovered(server)}
              onSelect={() => void check(server.name)}
            >
              <Zap className="h-3.5 w-3.5 mr-2" />
              {t('mcp:row.testConnection')}
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      ),
    };
  }

  const refreshed = refresh.data;
  const status = refresh.isError
    ? t('computer.options.refreshFailed')
    : refreshed
      ? refreshed.refreshed_tools
        ? t(refreshed.skills_uploaded ? 'computer.options.refreshDone' : 'computer.options.toolsOnly')
        : t(refreshed.skills_uploaded ? 'computer.options.skillsOnly' : 'computer.options.refreshSkipped')
      : null;

  return (
    <>
      <TabToolbar
        query={query}
        onQuery={setQuery}
        placeholder={t('plugins:workspaceSettings.searchConnectors')}
        workspaceName={workspaceName}
        status={status}
      >
        <HeaderButton
          disabled={!sandboxRunning || refresh.isPending}
          title={sandboxRunning ? undefined : t('plugins:workspaceSettings.refreshNeedsRunning')}
          onClick={() => refresh.mutate()}
        >
          {t('computer.options.refreshTools')}
        </HeaderButton>
        <HeaderButton variant="primary" icon={Plus} disabled={!!atCap} title={atCap} onClick={openAdd}>
          {t('mcp:list.addServer')}
        </HeaderButton>
      </TabToolbar>

      {error ? (
        <LoadFailed what={t('plugins:loadFailed.mcp')} error={error} onRetry={() => void refetch()} />
      ) : isLoading ? (
        <ListSkeleton rows={6} />
      ) : (
        <SettingList
          groups={connectorGroups(t, servers).map((group) => ({ ...group, items: group.items.map(itemFor) }))}
          query={query}
          empty={t('mcp:list.empty')}
          onSet={setEnabled}
        />
      )}

      <OverlayPortal>
        <AnimatePresence>
          {modal && (
            <McpServerModal
              {...modal}
              stacked
              allowDiscover={!!modal.initial && sandboxRunning}
              // Offered on a saved row only, which it checks as saved: the
              // name is locked on an edit, so it names that row.
              onDiscover={
                modal.initial ? (body: McpServerInput) => discover(body.name) : undefined
              }
              onProbe={probeMcpServer}
              note={modal.initial ? undefined : t('mcp:tab.addNote')}
              editLabels={{ title: t('mcp:tab.editTitle'), save: t('mcp:tab.editSave') }}
              saving={addMutation.isPending || updateMutation.isPending}
            />
          )}
        </AnimatePresence>
        <AnimatePresence>
          {importer && (
            <McpImportModal
              {...importer}
              stacked
              onImport={(payload) => importMutation.mutateAsync(payload)}
            />
          )}
        </AnimatePresence>
      </OverlayPortal>
    </>
  );
}
