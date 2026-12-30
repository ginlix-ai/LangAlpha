import { useState } from 'react';
import { useLocation, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { useOpenInNewTab } from '@/components/PageTabs/useOpenInNewTab';
import { useChatRoute } from '@/components/Sidebar/useChatRoute';
import { toast } from '@/components/ui/use-toast';
import { botsQuery } from '@/hooks/useBots';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useWorkspaceLabel } from '@/hooks/useWorkspaceLabel';
import { copyText } from '@/lib/clipboard';
import { relativeTime } from '@/lib/format';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { placeHref } from '@/lib/sharedLinks';
import { useArchiveThreadConfirm } from '@/pages/ChatAgent/components/threadArchiveAction';
import { archiveThreadRow, pinThreadRow, renameThreadRow, setThreadArchived } from '@/pages/ChatAgent/hooks/threadRowMutations';
import { useRemoveThread } from '@/pages/ChatAgent/hooks/useRemoveThread';
import { fileParams, threadPath, workspaceFilePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { foundPath } from '@/pages/ChatAgent/utils/findRoute';
import { useNewThread, usePlace, useWorkspaces } from './newWork';
import type { Names, ThreadRef, Verbs } from './rows';

/** How rows (and the preview) name workspaces, agents and times. */
export function useNames(): Names {
  const locale = useLocale();
  const now = useNow();
  const label = useWorkspaceLabel();
  const { byId, home } = useWorkspaces();
  // The bots the app already holds: the palette never asks for them itself.
  const { data: bots } = useQuery({ ...botsQuery, enabled: false });
  return {
    workspaceName: (id, given = '') => {
      const ws = byId.get(id);
      return ws ? label(ws) : given;
    },
    isHome: (id) => (byId.has(id) ? isHomeWorkspace(byId.get(id)) : id === home?.workspace_id),
    when: (iso) => relativeTime(iso, locale, now),
    botName: (botId) => bots?.find((bot) => bot.bot_id === botId)?.name,
  };
}

/**
 * Archiving a thread from the palette, which outlives the palette's own
 * content: a thread with a run going asks first, in a dialog that opens
 * after the palette has closed (a turn later, or the palette's focus trap
 * would take focus back from it) and stays up once it has. So the host,
 * mounted for good once the palette is first used, holds the dialog, and
 * the thread on screen gives way to the next one as it does in the sidebar.
 */
export function useArchiveThread() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { removeThread } = useRemoveThread(useChatRoute().currentThreadId);
  const { requestArchive, dialog } = useArchiveThreadConfirm();

  const archive = ({ threadId, workspaceId }: ThreadRef) =>
    removeThread(workspaceId, threadId, async () => {
      const ok = await archiveThreadRow(queryClient, workspaceId, threadId);
      toast(ok ? { title: t('thread.archived') } : { variant: 'destructive', title: t('thread.failedArchiveThread') });
      return ok;
    });
  return {
    archiveThread: (thread: ThreadRef) => void window.setTimeout(() => requestArchive(thread.threadId, () => void archive(thread)), 0),
    dialog,
  };
}

/**
 * Asking where to save a copy of a shared file, held by the palette's host as
 * archiving is (`useArchiveThread`): it opens once the palette has closed.
 */
export function useSaveShared() {
  const [saving, setSaving] = useState<SharedFileRef | null>(null);
  return { saving, saveShared: (file: SharedFileRef) => void window.setTimeout(() => setSaving(file), 0), close: () => setSaving(null) };
}

/** What the palette's rows do in the app. Each runs after the palette has closed. */
export function useVerbs({ archiveThread, saveShared }: Pick<Verbs, 'archiveThread' | 'saveShared'>): Verbs {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const location = useLocation();
  const label = useWorkspaceLabel();
  const { currentWorkspaceId, currentThreadId } = useChatRoute();
  const { byId } = useWorkspaces();
  const names = useNames();
  const newWork = usePlace();
  const newThread = useNewThread(newWork.workspaceId);
  const openInNewTab = useOpenInNewTab();
  /** Opens something in the panel of the chat on screen, by the parameters its address takes (`useDeepLink`). */
  const beside = (params: URLSearchParams) =>
    navigate({ pathname: location.pathname, search: `?${params}` }, { state: location.state });
  // In the chat on screen when the file is in its workspace, else on the workspace's page.
  const openFile = (workspaceId: string, path: string, fragment = '') => {
    if (currentThreadId && currentWorkspaceId === workspaceId) beside(fileParams(path, fragment));
    else navigate(workspaceFilePath(workspaceId, path, fragment), { state: { workspaceName: label(byId.get(workspaceId)) || undefined } });
  };

  return {
    ...names,
    t,
    newWork,
    // A thread opens in its workspace without looking it up, as a restored
    // session does; what was found in it is in the address (findRoute).
    openThread: (threadId, workspaceId, also = {}) => navigate(threadPath(threadId), { state: { workspaceId, ...also } }),
    openFound: (found, workspaceId) => navigate(foundPath(found), { state: { workspaceId, ...(found.postId ? { groupChat: true } : {}) } }),
    newThread,
    openFile,
    openPlace: (place, within) => {
      if (place.kind === 'workspace') {
        openFile(place.workspace_id, place.path, within.hash.slice(1));
        return;
      }
      const href = placeHref(place, within);
      // A chat takes a place in the Drive as the Drive page's own query.
      if (currentThreadId && place.kind !== 'thread') beside(new URLSearchParams({ drive: href.slice(href.indexOf('?') + 1) }));
      else navigate(href);
    },
    saveShared,
    go: (path) => navigate(path),
    copy: (text) =>
      void copyText(text).then(
        () => toast({ title: t('common.copied') }),
        () => toast({ variant: 'destructive', title: t('commandPalette:palette.copyFailed') }),
      ),
    openInNewTab,
    renameThread: (thread, title) => void renameThreadRow(queryClient, thread.workspaceId, thread.threadId, title, thread.savedTitle, t),
    pinThread: (thread, pinned) =>
      void pinThreadRow(queryClient, thread.workspaceId, thread.threadId, pinned).then((ok) =>
        toast(
          ok
            ? { title: pinned ? t('commandPalette:palette.pinned') : t('commandPalette:palette.unpinned') }
            : { variant: 'destructive', title: pinned ? t('thread.failedPinThread') : t('thread.failedUnpinThread') },
        ),
      ),
    archiveThread,
    unarchiveThread: (thread) =>
      void setThreadArchived(queryClient, thread.workspaceId, thread.threadId, false).then((ok) =>
        toast(ok ? { title: t('commandPalette:palette.unarchived') } : { variant: 'destructive', title: t('commandPalette:palette.unarchiveFailed') }),
      ),
  };
}
