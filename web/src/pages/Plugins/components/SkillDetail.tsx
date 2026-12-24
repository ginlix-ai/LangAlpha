import { useId, useState, type ReactNode } from 'react';
import type { TFunction } from 'i18next';
import { Trans, useTranslation } from 'react-i18next';
import { Trash2 } from 'lucide-react';
import { ConfirmStrip } from '@/components/mcp/McpPrimitives';
import { useOrgCatalogEnabled } from '@/hooks/useOrgCatalog';
import { useSkillContent } from '@/hooks/useSkills';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes, mediumDate } from '@/lib/format';
import type { PluginInfo, SkillInfo } from '@/pages/ChatAgent/utils/api';
import { isPluginOwned, isPluginSuppressed, scopeWorkspaceId, skillScope } from '../utils/provenance';
import type { useSkillActions } from '../hooks/useSkillActions';
import { skillRowKey } from '../utils/rowKeys';
import {
  DetailAsideBlock,
  DetailCallout,
  DetailFacts,
  DetailHeader,
  DetailPage,
} from './DetailPage';
import { PublishToOrgRow } from './orgCatalog/PublishToOrgRow';
import { CommandChip } from './surface/Surface';
import { useSectionNav } from '../hooks/useSectionNav';
import { scopeOff } from '../utils/scopeOff';
import { ScopeControl, type ScopeWorkspace } from './ScopeControl';
import { MetaLine, OnOffControl, PageButton } from './pluginsPage/parts';
import { skillSourceLabel } from './pluginsPage/pluginStatus';
import { useCatalogPlugins } from '../hooks/useCatalogPlugins';
import { useHomeOption } from '../hooks/useWorkspaceOptions';
import { CommandBox } from './pluginsPage/CommandBox';
import { SkillDocument } from './pluginsPage/SkillDocument';
import { SkillFiles } from './pluginsPage/SkillFiles';

/**
 * A skill's page. Its tile is the skill kind's glyph, never a vendor's: a
 * skill is its instructions, so the SKILL.md sits at the center, rendered,
 * with the raw file a click away. Beside it, the files that come with it
 * (references, scripts), the command that runs it, the workspaces it reaches,
 * and where it came from.
 *
 * The switch stays live while the skill's plugin is off. A suppressed row
 * still owns its own `enabled`, and that flag decides whether it comes back
 * with the plugin, so the switch is the one way to leave a single skill out
 * before switching its plugin back on.
 */

/** What a page shows differently for a skill the organization's catalog
 *  delivers and for one of the user's own (or a plugin's, or the platform's). */
interface OriginSlots {
  controls?: ReactNode;
  command: ReactNode;
  footer: ReactNode;
  versionMeta?: ReactNode;
}

/** Its maintainers change it; the viewer chooses only the workspaces it runs in. */
function orgSkillSlots(t: TFunction, skill: SkillInfo, openCatalogItem: (() => void) | null): OriginSlots {
  return {
    command: skill.command ? (
      <>
        <CommandChip command={skill.command} />
        <p className="pp-note">{t('plugins:skillsPage.commandNote')}</p>
      </>
    ) : (
      <p className="pp-note">{t('plugins:skillsPage.noCommand')}</p>
    ),
    footer: (
      <div className="pp-verbs">
        {openCatalogItem && <PageButton onClick={openCatalogItem}>{t('plugins:skillsPage.openInCatalog')}</PageButton>}
        <p className="pp-note">{t('plugins:skillsPage.orgNote')}</p>
      </div>
    ),
    versionMeta:
      skill.catalog_version != null
        ? skill.catalog_draft
          ? t('plugins:skillsPage.orgDraft', { v: skill.catalog_version })
          : t('plugins:orgCatalog.item.liveVersion', { v: skill.catalog_version })
        : null,
  };
}

function ownSkillSlots(
  t: TFunction,
  skill: SkillInfo,
  {
    actions,
    busy,
    locked,
    startEditingCommand,
    workspaceName,
  }: {
    actions: ReturnType<typeof useSkillActions>;
    busy: boolean;
    locked: boolean;
    startEditingCommand: boolean;
    /** The workspace a workspace's own skill lives in; null for the account's. */
    workspaceName: string | null;
  },
): OriginSlots {
  // A workspace's own skill runs nowhere else, so removing it is that
  // workspace's loss alone; the account-tier copy said every workspace.
  let footer: ReactNode;
  if (!skill.deletable) {
    footer = (
      <p className="pp-note">
        {isPluginOwned(skill) && skill.origin !== 'platform'
          ? t('plugins:skillsPage.pluginNote', { plugin: skill.plugin_name })
          : t('plugins:skillsPage.builtinNote')}
      </p>
    );
  } else if (actions.confirmingRemove(skill)) {
    footer = (
      <ConfirmStrip
        message={
          workspaceName
            ? t('plugins:skillsPage.removeConfirmIn', { skill: skill.name, workspace: workspaceName })
            : t('plugins:skillsPage.removeConfirm', { skill: skill.name })
        }
        confirmLabel={actions.deletePending ? t('common.loading') : t('plugins:skillsPage.removeYes')}
        cancelLabel={t('plugins:skills.deleteConfirmNo')}
        pending={actions.deletePending}
        onConfirm={() => void actions.confirmDelete()}
        onCancel={actions.cancelDelete}
      />
    );
  } else {
    footer = (
      <div className="pp-verbs">
        <PageButton variant="danger" icon={<Trash2 />} onClick={() => actions.requestDelete(skill)}>
          {t('plugins:skillsPage.removeNamed', { skill: skill.name })}
        </PageButton>
        <p className="pp-note">
          {workspaceName
            ? t('plugins:skillsPage.removeNoteIn', { workspace: workspaceName })
            : t('plugins:skillsPage.removeNote')}
        </p>
      </div>
    );
  }
  return {
    controls: (
      <OnOffControl
        enabled={skill.enabled}
        name={skill.name}
        disabled={busy || locked}
        onToggle={() => void actions.toggle(skill, !skill.enabled)}
      />
    ),
    command: skill.command ? (
      <CommandBox
        // A save lands as a new command; the box closes on it.
        key={skill.command}
        command={skill.command}
        startEditing={startEditingCommand}
        saving={busy}
        onSave={(next) => void actions.saveCommand(skill, next)}
      />
    ) : (
      <p className="pp-note">{t('plugins:skillsPage.noCommand')}</p>
    ),
    footer,
  };
}

export function SkillDetail({
  skill,
  onClose,
  actions,
  workspaces,
  workspacesLoading,
  workspaceName,
  plugin,
  startEditingCommand = false,
  onOpenPlugin,
}: {
  skill: SkillInfo;
  onClose: () => void;
  actions: ReturnType<typeof useSkillActions>;
  workspaces: ScopeWorkspace[];
  workspacesLoading: boolean;
  /** The one workspace a workspace-tier skill lives in. */
  workspaceName: string | null;
  /** The package that brought it, when one did. */
  plugin: PluginInfo | null;
  /** Opened from "Edit command": the command box starts open. */
  startEditingCommand?: boolean;
  onOpenPlugin: (name: string) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const catalogOn = useOrgCatalogEnabled();
  const { openDetail } = useSectionNav();
  const catalogPlugins = useCatalogPlugins();
  const home = useHomeOption();
  const labelId = useId();
  const [file, setFile] = useState('SKILL.md');
  // SKILL.md carries the folder's listing; the open file is fetched on its own.
  const contentScope = skillScope(skill);
  const listingQuery = useSkillContent(skill.name, contentScope);
  const contentQuery = useSkillContent(skill.name, contentScope, file);
  const files = listingQuery.data?.files ?? [];
  const key = skillRowKey(skill);
  const toggling = actions.togglingName === key;
  const lockedByUserTier = skill.disabled_scope === 'user';
  const wsId = scopeWorkspaceId(contentScope);
  const pluginOwned = isPluginOwned(skill);
  const pluginName = skill.plugin_name;
  const catalogItem = skill.catalog_item_id;
  const slots =
    skill.origin === 'org'
      ? orgSkillSlots(t, skill, catalogItem ? () => openDetail({ kind: 'org', name: catalogItem }) : null)
      : ownSkillSlots(t, skill, {
          actions,
          busy: toggling,
          // A switch here would turn off the organization's skill of the name,
          // the one the agent gets, not this one.
          locked: lockedByUserTier || !!skill.shadowed_by_org,
          startEditingCommand,
          workspaceName: wsId ? (workspaceName ?? t('plugins:skillsPage.thisWorkspace')) : null,
        });
  const publishable = (skill.origin === 'user' || skill.origin === 'workspace') && !pluginOwned && catalogOn;
  const source = skillSourceLabel(t, skill, plugin, catalogPlugins);

  const scope =
    skill.origin === 'workspace' && wsId ? (
      <ScopeControl
        workspaces={workspaces}
        loading={workspacesLoading}
        scopeWorkspaceId={wsId}
        busy={actions.movingName === key}
        moveToAllBlockedReason={
          // The move 409s on the known destination collision, so a shadowing
          // row is not offered a move that is certain to fail.
          skill.shadows_inherited ? t('plugins:scope.moveShadowBlocked') : null
        }
        onMove={(to) => void actions.move(skill, to)}
      />
    ) : (
      <ScopeControl
        workspaces={workspaces}
        loading={workspacesLoading}
        scopeWorkspaceId={null}
        disabledWorkspaceIds={skill.disabled_workspace_ids ?? []}
        off={scopeOff(skill)}
        homeWorkspace={home}
        busy={toggling || actions.movingName === key}
        moveBlockedReason={
          // A package's skills live at the account tier; moving one into a
          // workspace would detach it from its owner as a side effect.
          pluginOwned ? t('plugins:scope.movePluginBlocked', { plugin: skill.plugin_name }) : null
        }
        // A shadowed row's workspace switch would reach the organization's skill, as its own switch would.
        onSetWorkspaceDisabled={
          skill.shadowed_by_org
            ? undefined
            : (id, disabled) => void actions.setWorkspaceDisabled(skill, id, disabled)
        }
        onMove={
          skill.origin === 'user' && !pluginOwned ? (to) => void actions.move(skill, to) : undefined
        }
      />
    );

  const pluginFact =
    pluginName && plugin ? (
      <button
        type="button"
        className="pp-note-link pp-fact-button"
        onClick={() => onOpenPlugin(pluginName)}
      >
        {skill.plugin_name}
      </button>
    ) : (
      (skill.plugin_name ?? null)
    );

  const metaParts = [
    pluginName && plugin ? (
      <span key="plugin">
        <Trans
          i18nKey="plugins:skillsPage.fromPlugin"
          values={{ plugin: skill.plugin_name }}
          // Not `link`: the parser reads that as the void HTML element and
          // drops the name it wraps, leaving an empty button.
          components={{
            open: (
              <button
                type="button"
                className="pp-note-link pp-meta-link"
                onClick={() => onOpenPlugin(pluginName)}
              />
            ),
          }}
        />
      </span>
    ) : skill.plugin_name ? (
      <span key="plugin">{skill.plugin_name}</span>
    ) : null,
    <span key="source">
      {/* A bare workspace name reads as a tag; this says it runs nowhere else. */}
      {skill.origin === 'workspace' && workspaceName
        ? t('plugins:skillsPage.workspaceNote', { name: workspaceName })
        : source}
    </span>,
    slots.versionMeta ? <span key="version">{slots.versionMeta}</span> : null,
    isPluginSuppressed(skill) ? <span key="off">{t('plugins:skillsPage.pluginOff')}</span> : null,
    lockedByUserTier ? <span key="locked">{t('plugins:skills.userDisabledBadge')}</span> : null,
  ];

  return (
    <DetailPage
      labelId={labelId}
      onClose={onClose}
      crumb={skill.name}
      header={
        <DetailHeader
          name={skill.name}
          labelId={labelId}
          kind="skill"
          meta={<MetaLine parts={metaParts} />}
          description={skill.description || undefined}
          controls={slots.controls}
        />
      }
      lead={
        skill.shadowed_by_org ? (
          <DetailCallout title={t('plugins:skillsPage.shadowedByOrgShort')}>
            {t('plugins:skillsPage.shadowedByOrgBody')}
          </DetailCallout>
        ) : undefined
      }
      aside={
        <>
          {files.length > 1 && (
            <DetailAsideBlock title={t('plugins:skillsPage.files')}>
              <SkillFiles files={files} selected={file} onSelect={setFile} />
            </DetailAsideBlock>
          )}
          <DetailAsideBlock title={t('plugins:skillsPage.command')}>
            {slots.command}
          </DetailAsideBlock>
          <DetailAsideBlock title={t('plugins:skillsPage.workspacesTitle')}>{scope}</DetailAsideBlock>
          {publishable && (
            <DetailAsideBlock title={t('plugins:orgCatalog.publish.title')}>
              <PublishToOrgRow skill={skill} />
            </DetailAsideBlock>
          )}
          <DetailAsideBlock title={t('plugins:detail.info')}>
            <DetailFacts
              items={[
                [t('plugins:skillsPage.plugin'), pluginFact],
                [t('plugins:detail.sourceLabel'), source],
                [t('plugins:detail.author'), plugin?.author ?? null],
                [t('plugins:detail.version'), plugin?.version ?? null],
                [t('plugins:detail.tools'), skill.tools.length > 0 ? skill.tools.join(', ') : null],
                [t('plugins:detail.size'), skill.size_bytes > 0 ? formatBytes(skill.size_bytes, locale) : null],
                [t('plugins:detail.updated'), skill.updated_at ? mediumDate(new Date(skill.updated_at), locale) : null],
              ]}
            />
          </DetailAsideBlock>
        </>
      }
      footer={slots.footer}
    >
      <SkillDocument
        key={file}
        path={file}
        content={contentQuery.data?.content}
        size={contentQuery.data?.size}
        loading={contentQuery.isLoading}
        failed={contentQuery.isError}
      />
    </DetailPage>
  );
}
