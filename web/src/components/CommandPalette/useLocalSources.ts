import { useLocation, useNavigate } from 'react-router';
import { FolderOpen, FolderPlus, Layers, Moon, Settings, TextSearch, Sparkles, SquarePen, Sun, Timer, Wand2 } from 'lucide-react';
import { useOpenCreateWorkspace } from '@/components/CreateWorkspaceHost';
import { useNavItems } from '@/components/nav/useNavItems';
import { useTheme } from '@/contexts/ThemeContext';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { useAppearance } from '@/hooks/useAppearance';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useSkills } from '@/hooks/useSkills';
import { useWorkspaceLabel } from '@/hooks/useWorkspaceLabel';
import { isDesktopShell } from '@/lib/desktop';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { useThreadKind } from '@/pages/ChatAgent/hooks/useThreadKind';
import type { SkillInfo } from '@/pages/ChatAgent/utils/api/skills';
import { threadPath, workspacePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { findOf, withFind } from '@/pages/ChatAgent/utils/findRoute';
import { useChatRoute } from '@/components/Sidebar/useChatRoute';
import { useSaveFailureToast } from '@/pages/Settings/panels/usePreferenceWrite';
import { SECTIONS, searchableSettings, sectionOffered, settingSearchText } from '@/pages/Settings/sections';
import { usePortalHost } from '@/components/AccountPortal/PortalHost';
import { portalNavIcon, portalSearchPages } from '@/components/AccountPortal/portalNav';
import { portalSettingsPath } from '@/components/AccountPortal/portalPaths';
import type { Workspace } from '@/types/api';
import { inNewTab, runs, type Verbs } from './rows';
import type { PaletteItem } from './types';

/**
 * What the palette finds in the browser, as rows: the user's workspaces, the
 * skills of where new work goes, and the app's pages, settings and actions.
 * Every keystroke matches these at once.
 */
export function useLocalSources(v: Verbs) {
  const { t, newWork } = v;
  const navigate = useNavigate();
  const location = useLocation();
  const label = useWorkspaceLabel();
  const navItems = useNavItems();
  const { theme } = useTheme();
  const { pickTheme } = useAppearance();
  const reportSaveFailure = useSaveFailureToast();
  const features = useFeatures().data;
  const offered = useServerPacks();
  const openCreateWorkspace = useOpenCreateWorkspace();
  const { data: workspacesData } = useAllWorkspaces({ sortBy: 'activity', includeHome: true });
  // The skills of the place a picked skill's thread runs in, Home's included.
  const { data: skills = [] } = useSkills({ workspaceId: newWork.workspaceId ?? null });

  const workspaceRow = (ws: Workspace): PaletteItem => {
    const name = label(ws);
    const isHome = isHomeWorkspace(ws);
    return {
      id: `workspace:${ws.workspace_id}`,
      icon: isHome ? Layers : FolderOpen,
      title: name,
      keywords: isHome ? t('agents.home') : undefined,
      meta: isHome ? t('agents.home') : t('commandPalette:palette.kind.workspace'),
      place: { kind: 'workspace', workspaceId: ws.workspace_id, name },
      actions: [
        runs('open', t('commandPalette:palette.do.open'), FolderOpen, () =>
          navigate(workspacePath(ws.workspace_id), { state: { workspaceName: name, workspaceStatus: ws.status ?? null } }),
        ),
        ...inNewTab(workspacePath(ws.workspace_id), v),
        runs('new-thread', t('commandPalette:palette.do.newThreadIn', { workspace: name }), SquarePen, () => v.newThread(ws.workspace_id)),
      ],
    };
  };

  // Only a skill with a command can be picked in the composer.
  const skillRow = (skill: SkillInfo): PaletteItem => {
    const detail = `/plugins?detail=${encodeURIComponent(`skill:${skill.name}`)}${skill.workspace_id ? `&dws=${skill.workspace_id}` : ''}`;
    const plugins = runs('plugins', t('commandPalette:palette.do.openInPlugins'), Wand2, () => navigate(detail));
    const command = skill.command;
    return {
      id: `skill:${skill.workspace_id ?? ''}:${skill.name}`,
      icon: Wand2,
      title: skill.name,
      keywords: `${command ?? ''} ${skill.description}`,
      meta: skill.description,
      actions:
        command && newWork.canStartThread
          ? [
              runs(
                'use',
                t('commandPalette:palette.do.useSkill'),
                Sparkles,
                () =>
                  v.newThread(undefined, {
                    message: `/${command} `,
                    commands: [{ type: 'skill', name: command, skillName: skill.name, description: skill.description }],
                  }),
                newWork.pending,
              ),
              plugins,
            ]
          : [plugins],
    };
  };

  const pages: PaletteItem[] = [
    ...navItems.map((nav) => ({ path: nav.key, title: t(nav.labelKey), icon: nav.icon })),
    { path: '/settings', title: t('sidebar.settings'), icon: Settings },
  ].map(({ path, title, icon }) => ({
    id: `page:${path}`,
    icon,
    title,
    keywords: t('commandPalette:palette.kind.page'),
    meta: t('commandPalette:palette.kind.page'),
    actions: [runs('open', t('commandPalette:palette.do.open'), icon, () => navigate(path)), ...inNewTab(path, v)],
  }));

  // As in Settings' own search: a section the portal's pages replace opens
  // nothing the rail shows, and those pages are found in its place.
  const portalNav = usePortalHost()?.nav ?? null;
  const portalListed = portalNav !== null;
  const settings = searchableSettings(isDesktopShell(), (key) => isFeatureEnabled(features, key), offered)
    .filter((entry) => sectionOffered(entry.section, portalListed, offered))
    .map((entry): PaletteItem => {
    const section = SECTIONS[entry.section];
    return {
      id: `setting:${entry.anchor}`,
      icon: section.icon,
      title: t(entry.labelKey),
      keywords: settingSearchText(entry, t),
      meta: `${t('sidebar.settings')} › ${t(section.labelKey)}`,
      actions: [
        runs('open', t('commandPalette:palette.do.open'), section.icon, () =>
          navigate(`/settings?tab=${entry.section}#${entry.anchor}`, { state: { focusSetting: true } }),
        ),
      ],
    };
  });

  const portalPages = portalSearchPages(portalNav).map(({ item, group }): PaletteItem => {
    const icon = portalNavIcon(item.icon);
    const where = group ?? t('settings:group.account');
    const path = portalSettingsPath(item.path);
    return {
      id: `portal:${item.path}`,
      icon,
      title: item.label,
      keywords: `${item.label} ${where}`,
      meta: `${t('sidebar.settings')} › ${where}`,
      actions: [runs('open', t('commandPalette:palette.do.open'), icon, () => navigate(path))],
    };
  });

  // The thread on screen's find bar, which a phone has no ⌘F for. In the
  // address, so the chat opens it without the palette reaching into it. A
  // group chat has no find bar.
  const { currentThreadId } = useChatRoute();
  const { kind } = useThreadKind(currentThreadId);
  const findable = currentThreadId && location.pathname === threadPath(currentThreadId) && kind === 'thread';

  const nextTheme = theme === 'dark' ? 'light' : 'dark';
  /** One of the app's actions: `name` is its keywords' key, and its id. */
  const action = (name: string, title: string, icon: PaletteItem['icon'], run: () => void, meta?: string, pending = false): PaletteItem => ({
    id: `action:${name}`,
    icon,
    title,
    keywords: t(`commandPalette:palette.keywords.${name}`),
    meta,
    actions: [runs('run', t('commandPalette:palette.do.run'), icon, run, pending)],
  });
  const actions = [
    ...(newWork.canStartThread ? [action('newThread', t('commandPalette:palette.action.newThread'), SquarePen, () => v.newThread(undefined), newWork.where, newWork.pending)] : []),
    // A turn later: the dialog's field takes focus as it mounts, and in the
    // same commit the palette's focus trap would take it back.
    action('newWorkspace', t('commandPalette:palette.action.newWorkspace'), FolderPlus, () => window.setTimeout(() => openCreateWorkspace?.(), 0)),
    // On the page already, the automation and run open there stay in the
    // address: a discard the page asks about first may be declined.
    action('newAutomation', t('commandPalette:palette.action.newAutomation'), Timer, () => {
      const params = new URLSearchParams(location.pathname === '/automations' ? location.search : '');
      params.set('new', 'custom');
      navigate(`/automations?${params}`);
    }),
    ...(findable
      ? [action('find', t('commandPalette:palette.action.find'), TextSearch, () =>
          navigate({ pathname: location.pathname, search: withFind(location.search, findOf('')) }, { replace: true, state: location.state }))]
      : []),
    action(
      'theme',
      nextTheme === 'light' ? t('commandPalette:palette.action.lightTheme') : t('commandPalette:palette.action.darkTheme'),
      nextTheme === 'light' ? Sun : Moon,
      () => void reportSaveFailure(pickTheme(nextTheme)),
    ),
  ];

  return {
    workspaces: (workspacesData?.workspaces ?? []).map(workspaceRow),
    skills: skills.map(skillRow),
    pages,
    settings: [...settings, ...portalPages],
    actions,
  };
}

export type LocalSources = ReturnType<typeof useLocalSources>;
