import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { LogIn, LogOut } from 'lucide-react';
import { DropdownMenuItem } from '@/components/ui/dropdown-menu';
import { toast } from '@/components/ui/use-toast';
import { useAccount } from '@/hooks/useAccount';
import { useOrgConnectors } from '@/hooks/useMcpServers';
import { authSessionCheck } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { BrandMark } from '@/pages/ChatAgent/components/mcp/BrandMark';
import {
  formatApiErrorDetail,
  signOutOrgConnector,
  startOrgConnectorSignIn,
  type OrgConnector,
} from '@/pages/ChatAgent/utils/api';
import { RetryNote } from '../RetryNote';
import { orgCellState } from './orgCellState';
import { CellAction, CellMenu, CellState, SurfaceCell, SurfaceGrid, SurfaceSection } from '../surface/Surface';

/**
 * A cell for a connector the account's organization sets up. The member signs
 * in or out, and switches one off per workspace from a workspace; nothing here
 * edits or removes one, and no address is shown.
 */
export function OrgConnectorCell({ connector: c }: { connector: OrgConnector }) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const [busy, setBusy] = useState(false);

  const signIn = async () => {
    setBusy(true);
    // The sign-in is this account's: an answer after it has gone opens nothing.
    const stillWanted = authSessionCheck();
    try {
      const started = await startOrgConnectorSignIn(c.id, `${window.location.pathname}${window.location.search}`, { stillWanted });
      if (started) window.location.assign(started.authorize_url);
      else setBusy(false);
    } catch (err) {
      if (!stillWanted()) return;
      setBusy(false);
      toast({ variant: 'destructive', title: t('org:organization.connectors.signInFailed'), description: formatApiErrorDetail(err, t) });
    }
  };
  const signOut = async () => {
    setBusy(true);
    try {
      await signOutOrgConnector(c.id);
      await queryClient.invalidateQueries({ queryKey: queryKeys.mcp.orgConnectors() });
    } catch (err) {
      toast({ variant: 'destructive', title: t('org:organization.connectors.signOutFailed'), description: formatApiErrorDetail(err, t) });
    } finally {
      setBusy(false);
    }
  };

  const state = orgCellState(c);
  const off = c.disabled_workspace_ids.length;
  const meta = off > 0
    ? t('org:organization.connectors.offIn', { count: off })
    : c.auth === 'shared'
      ? t('org:organization.connectors.shared')
      : state !== 'sign_in' && state !== 'sign_in_again'
        ? t('org:organization.connectors.yourSignIn')
        : null;
  const tools = c.discovery === 'ok' && (c.tool_count ?? 0) > 0
    ? t('mcp:row.toolCount', { count: c.tool_count })
    : null;
  const line = state === 'sign_in' ? t('org:organization.connectors.signInLine', { name: c.name })
    : state === 'sign_in_again' ? t('org:organization.connectors.signInStopped')
    : state === 'not_answering' ? t('org:organization.connectors.notAnswering')
    : c.description || tools;
  const trailing = state === 'sign_in' || state === 'sign_in_again' ? (
    <CellAction
      icon={<LogIn className="h-3.5 w-3.5" aria-hidden />}
      disabled={busy}
      onClick={() => void signIn()}
    >
      {state === 'sign_in' ? t('org:organization.connectors.signIn') : t('org:organization.connectors.signInAgain')}
    </CellAction>
  ) : state === 'not_answering' ? (
    <CellState state="warn" label={t('org:organization.connectors.notAnswering')} />
  ) : (
    <CellState state="on" />
  );
  // The member's one verb on a connector they signed in to.
  const menu = c.auth === 'member' && c.connection_status !== null ? (
    <CellMenu label={t('mcp:row.actionsAria', { name: c.name })}>
      <DropdownMenuItem disabled={busy} onSelect={() => void signOut()}>
        <LogOut className="h-4 w-4" aria-hidden />
        {t('org:organization.connectors.signOut')}
      </DropdownMenuItem>
    </CellMenu>
  ) : undefined;
  return (
    <SurfaceCell
      mark={<BrandMark name={c.name} kind="server" size="md" />}
      name={c.name}
      meta={meta}
      line={line}
      lineTone={state === 'sign_in_again' || state === 'not_answering' ? 'warn' : 'default'}
      trailing={trailing}
      menu={menu}
    />
  );
}

/**
 * The organization's connectors, above the member's own: shared ones ready to
 * use, and ones each member signs in to with their own account. `connectors`
 * are the ones the page's search and filter leave, without those that need
 * the member. Renders nothing for an account with no organization.
 */
export function OrgConnectorsSection({ connectors }: { connectors: readonly OrgConnector[] }) {
  const { t } = useTranslation();
  const { organization, orgT } = useAccount();
  const query = useOrgConnectors();

  if (!organization) return null;
  if (query.isError && !query.data) {
    return (
      <div className="connector-notes">
        <RetryNote text={t('org:organization.connectors.unreadable')} onRetry={() => void query.refetch()} />
      </div>
    );
  }
  if (connectors.length === 0) return null;

  return (
    <SurfaceSection
      title={t('org:organization.connectors.title')}
      count={connectors.length}
      note={orgT('org:organization.connectors.setUpBy')}
    >
      <SurfaceGrid>{connectors.map((c) => <OrgConnectorCell key={c.id} connector={c} />)}</SurfaceGrid>
    </SurfaceSection>
  );
}
