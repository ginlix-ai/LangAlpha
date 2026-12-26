import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import { Trash2, Upload } from 'lucide-react';
import { AnimatePresence } from '@/lib/framer';
import { queryKeys } from '@/lib/queryKeys';
import { usePlugins } from '@/hooks/usePlugins';
import {
  invalidateSkillFanout,
  useDeleteWorkspaceSkill,
  useSkills,
  useUploadWorkspaceSkill,
} from '@/hooks/useSkills';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { OverlayPortal } from '@/components/ui/overlay-portal';
import { toast } from '@/components/ui/use-toast';
import {
  ConfirmStrip,
  HeaderButton,
  KebabTrigger,
  ListSkeleton,
  TagBadge,
} from '@/components/mcp/McpPrimitives';
import { LoadFailed } from '@/pages/Plugins/components/LoadFailed';
import { PluginSuppressedBadge } from '@/pages/Plugins/components/PluginBadges';
import { SkillUploadModal } from '@/pages/Plugins/components/SkillUploadModal';
import { runBulk } from '@/pages/Plugins/utils/bulkRun';
import { detailHref } from '@/pages/Plugins/utils/detailParam';
import { skillScope, skillScopeParam, skillSections } from '@/pages/Plugins/utils/provenance';
import { formatApiErrorDetail, setWorkspaceSkillEnabled, type SkillInfo } from '../../utils/api';
import { SettingList, type SettingItem } from './SettingList';
import { TabToolbar } from './TabToolbar';

/** A workspace's own skill may take the name of one of the account's. */
const keyOf = (skill: SkillInfo) => `${skill.origin}:${skill.name}`;

/**
 * Which skills this workspace uses: its own, which are uploaded and removed
 * here and take the place of an account skill by the same name, and the
 * account's, which a switch turns off in this workspace alone. One switched off
 * for the account is locked here, since no workspace can undo that. A name
 * opens the skill's page on Plugins, where the rest of it is changed.
 */
export function SkillsTab({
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
  const { data: skills, isLoading, error, refetch } = useSkills({ workspaceId, includeDisabled: true });
  const { data: pluginData } = usePlugins();
  const uploadMutation = useUploadWorkspaceSkill(workspaceId);
  const deleteMutation = useDeleteWorkspaceSkill();
  const [uploadOpen, setUploadOpen] = useState(false);
  const [removing, setRemoving] = useState<string | null>(null);

  useEffect(() => {
    onCovered(uploadOpen);
    return () => onCovered(false);
  }, [uploadOpen, onCovered]);

  async function setEnabled(items: SettingItem[], enabled: boolean) {
    const { failed } = await runBulk(items, (item) =>
      setWorkspaceSkillEnabled(workspaceId, item.name, enabled),
    );
    if (failed.length > 0) {
      toast({
        variant: 'destructive',
        title: t('plugins:skills.toggleFailed'),
        description: formatApiErrorDetail(failed[0].error, t),
      });
    }
    invalidateSkillFanout(queryClient);
    await queryClient.refetchQueries(
      { queryKey: queryKeys.skills.list(true, workspaceId), exact: true },
      { cancelRefetch: false },
    );
  }

  async function remove(name: string) {
    try {
      await deleteMutation.mutateAsync({ workspaceId, name });
      setRemoving(null);
    } catch (err) {
      // The question stays up on failure, to retry or cancel.
      toast({
        variant: 'destructive',
        title: t('plugins:skills.deleteFailed'),
        description: formatApiErrorDetail(err, t),
      });
    }
  }

  function itemFor(skill: SkillInfo): SettingItem {
    const own = skill.origin === 'workspace';
    const lockedByAccount = skill.disabled_scope === 'user';
    const shadowed = !!skill.shadowed_by_org;
    return {
      key: keyOf(skill),
      name: skill.name,
      description: skill.description,
      enabled: skill.enabled,
      // A shadowed skill's switch would reach the organization's instead.
      locked: lockedByAccount || shadowed,
      onOpen: () => {
        onClose();
        // By its scope: an organization's skill and the user's own may share a name.
        void navigate(
          detailHref({ kind: 'skill', name: skill.name, workspaceId: skillScopeParam(skillScope(skill)) }),
        );
      },
      tags: (
        <>
          {own && <span className="wss-tag">{t('plugins:workspaceSettings.onlyHere')}</span>}
          {skill.shadows_inherited && <TagBadge soft>{t('plugins:skills.shadowsBadge')}</TagBadge>}
          {lockedByAccount && <TagBadge soft>{t('plugins:skills.userDisabledBadge')}</TagBadge>}
          {shadowed && <TagBadge soft>{t('plugins:skillsPage.shadowedByOrgShort')}</TagBadge>}
          <PluginSuppressedBadge row={skill} />
        </>
      ),
      menu: own && skill.deletable && (
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <KebabTrigger aria-label={t('mcp:row.actionsAria', { name: skill.name })} />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem onSelect={() => setRemoving(skill.name)} variant="destructive">
              <Trash2 className="h-3.5 w-3.5 mr-2" />
              {t('plugins:skillsPage.remove')}
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      ),
      confirm: own && removing === skill.name && (
        <ConfirmStrip
          message={t('plugins:skills.removeHereConfirm', { skill: skill.name })}
          confirmLabel={
            deleteMutation.isPending ? t('common.loading') : t('plugins:skillsPage.removeYes')
          }
          cancelLabel={t('plugins:skills.deleteConfirmNo')}
          pending={deleteMutation.isPending}
          onConfirm={() => void remove(skill.name)}
          onCancel={() => setRemoving(null)}
        />
      ),
    };
  }

  const sections = skillSections(skills ?? [], pluginData?.plugins);
  const groups = [
    {
      key: 'own',
      title: t('plugins:skillsPage.addedByYou'),
      rows: [...sections.workspace, ...sections.own],
    },
    { key: 'org', title: t('plugins:skillsPage.organization'), rows: sections.org },
    ...sections.plugins.map((group) => ({
      key: `plugin:${group.name}`,
      title: group.name,
      rows: group.rows,
    })),
    { key: 'builtIn', title: t('plugins:skillsPage.builtIn'), rows: sections.builtIn },
  ].filter((group) => group.rows.length > 0);

  return (
    <>
      <TabToolbar
        query={query}
        onQuery={setQuery}
        placeholder={t('plugins:workspaceSettings.searchSkills')}
        workspaceName={workspaceName}
      >
        <HeaderButton variant="primary" icon={Upload} onClick={() => setUploadOpen(true)}>
          {t('plugins:skills.upload')}
        </HeaderButton>
      </TabToolbar>

      {error ? (
        <LoadFailed what={t('plugins:loadFailed.skills')} error={error} onRetry={() => void refetch()} />
      ) : isLoading ? (
        <ListSkeleton rows={6} />
      ) : (
        <SettingList
          groups={groups.map(({ rows, ...group }) => ({ ...group, items: rows.map(itemFor) }))}
          query={query}
          empty={t('plugins:workspaceSettings.noSkills')}
          onSet={setEnabled}
        />
      )}

      <OverlayPortal>
        <AnimatePresence>
          {uploadOpen && (
            <SkillUploadModal
              stacked
              workspaceId={workspaceId}
              onClose={() => setUploadOpen(false)}
              onUpload={(file, onProgress) => uploadMutation.mutateAsync({ file, onProgress })}
            />
          )}
        </AnimatePresence>
      </OverlayPortal>
    </>
  );
}
