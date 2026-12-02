/**
 * The main window's half of the shell's menus: declares the commands this page
 * can carry out, and carries them out with the router, never a reload.
 *
 * `export-pdf` is not declared: the app's PDF exports are per file, from the
 * file panel, with nothing page-wide for a menu item to trigger.
 */
import { useEffect, useEffectEvent, useMemo } from 'react';
import { useNavigate } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import shellParts from 'virtual:packs/shell';
import { useOpenCreateWorkspace } from '@/components/CreateWorkspaceHost';
import { useNewThread, usePlace } from '@/components/CommandPalette/useVerbs';
import { homeWorkspaceQuery } from '@/hooks/useHomeWorkspace';
import { useDesktopPacks } from '@/hooks/useDesktopPacks';
import { useServerPacks } from '@/hooks/useServerPacks';
import { useShellGates } from '@/components/nav/useNavItems';
import { appRoutePath, openingPathFor } from '@/lib/appRoutes';
import { canDesktopSettings, onMenuCommand, setMenuCommands, type DesktopMenuCommand } from '@/lib/desktop';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';

/** Commands that only go somewhere. Settings opens on its Desktop app section where the shell has one. */
const BASE_ROUTES: Partial<Record<DesktopMenuCommand, string>> = {
  'open-settings': canDesktopSettings() ? '/settings?tab=desktop' : '/settings',
  'go-automations': '/automations',
};

/** Commands carried out below rather than by going somewhere. */
const BASE_ACTIONS: readonly DesktopMenuCommand[] = ['new-thread', 'new-workspace', 'toggle-sidebar', 'go-chief-of-staff', 'open'];

interface PackCommand {
  command: DesktopMenuCommand;
  route: string;
  pack: string;
  gate?: string;
}

function packCommands(): PackCommand[] {
  const owners = new KeyOwners('menu commands');
  for (const command of [...Object.keys(BASE_ROUTES), ...BASE_ACTIONS]) owners.claim(command, BASE_OWNER);
  return shellParts.flatMap(({ pack, part }) =>
    Object.entries(part.menuCommands ?? {}).flatMap(([command, entry]) => {
      if (!entry) return [];
      owners.claim(command, pack);
      return [{
        command: command as DesktopMenuCommand,
        route: entry.route,
        pack,
        gate: entry.gate,
      }];
    }),
  );
}

const PACK_COMMANDS = packCommands();

const ROUTES: Partial<Record<DesktopMenuCommand, string>> = {
  ...BASE_ROUTES,
  ...Object.fromEntries(PACK_COMMANDS.map(({ command, route }) => [command, route])),
};

export default function MenuCommandHandler({ onToggleSidebar }: { onToggleSidebar?: () => void }) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const openCreateWorkspace = useOpenCreateWorkspace();
  const place = usePlace();
  const newThread = useNewThread(place.workspaceId);
  const canCreateWorkspace = !!openCreateWorkspace;
  const canToggleSidebar = !!onToggleSidebar;
  // As the sidebar draws a pack's item: offered while the server runs the
  // pack, and a gated one on its pack's settled `true`.
  const gates = useShellGates();
  const opening = openingPathFor(useServerPacks());
  useDesktopPacks();

  const commands = useMemo(() => {
    const declared: DesktopMenuCommand[] = ['new-thread', 'open-settings', 'go-chief-of-staff', 'go-automations', 'open'];
    if (canCreateWorkspace) declared.push('new-workspace');
    if (canToggleSidebar) declared.push('toggle-sidebar');
    for (const { command, pack, gate } of PACK_COMMANDS) {
      const answers = gates[pack];
      if (answers && (!gate || answers[gate] === true)) declared.push(command);
    }
    return declared;
  }, [canCreateWorkspace, canToggleSidebar, gates]);

  useEffect(() => setMenuCommands(commands), [commands]);
  // Gone (signed out, the welcome flow): the menus stop offering what nothing handles.
  useEffect(() => () => setMenuCommands([]), []);

  const run = useEffectEvent((command: DesktopMenuCommand, path?: string) => {
    const route = ROUTES[command];
    if (route) {
      navigate(route);
      return;
    }
    switch (command) {
      case 'new-thread':
        // Where the command palette's New thread goes: the workspace on
        // screen, else Home and its Chief of Staff. Until a linked thread's
        // workspace is known, the chat home, where the user picks.
        if (place.pending || !place.workspaceId) navigate('/chat');
        else newThread(place.workspaceId);
        return;
      case 'new-workspace':
        openCreateWorkspace?.();
        return;
      case 'toggle-sidebar':
        onToggleSidebar?.();
        return;
      case 'go-chief-of-staff':
        queryClient.ensureQueryData(homeWorkspaceQuery(queryClient)).then(
          (home) => navigate(`/chat/${home.workspace_id}`),
          () => navigate('/chat'),
        );
        return;
      case 'open': {
        if (!path) return;
        const target = appRoutePath(path);
        if (target) navigate(target);
        else if (path === '/') navigate(opening);
        return;
      }
      default:
        return;
    }
  });

  useEffect(() => onMenuCommand(({ command, path }) => run(command, path)), []);

  return null;
}
