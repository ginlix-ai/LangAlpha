import React, { useState } from 'react';
import { FileDown, Link2, RefreshCw } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useSearchParams } from 'react-router';
import { toast } from '@/components/ui/use-toast';
import { useEnsureArtifact } from '@/hooks/useArtifact';
import { targetFor } from '@/lib/artifactTarget';
import { ThreadLifecycleFeed } from '@/lib/threadLifecycle/ThreadLifecycleFeed';
import PublishDialog from '../ChatAgent/components/PublishDialog';
import { FileBotChip } from '../ChatAgent/components/filePanel/FileBotChip';
import {
  useArtifactVersionView, versionReducer, type VersionAction, type VersionStore,
} from '../ChatAgent/components/filePanel/useArtifactVersionView';
import { useAnsweredElsewhere } from '../ChatAgent/components/filePanel/useAnsweredElsewhere';
import { ArtifactFrames } from '../ChatAgent/components/viewers/html/ArtifactFrames';
import { ArtifactVersionPicker } from '../ChatAgent/components/viewers/html/ArtifactVersionPicker';
import { CommentTools } from '../ChatAgent/components/viewers/html/comments/CommentTools';
import { useCommentUi } from '../ChatAgent/components/viewers/html/comments/useCommentUi';
import { exportServedPdf } from '../ChatAgent/components/viewers/html/useHtmlActions';
import { buildServeUrl } from '../ChatAgent/components/viewers/html/wsfilesUrl';
import { readWorkspaceFile } from '../ChatAgent/utils/api/files';
import { shareLinkHref } from '../ChatAgent/utils/api/shareLinks';
import { ShareTopBar, ShareTopBarAction } from './ShareTopBar';
import type { SharedOwnerFileMetadata } from './api';
import './SharePage.css';

/** The one file this route shows stands where a panel's tab id would. */
const VIEW_ID = 'artifact-view';

/** `?v=` as a version, or null for the live file when it names none. */
function versionParam(raw: string | null): number | null {
  const v = Number(raw);
  return raw && Number.isInteger(v) && v >= 1 ? v : null;
}

/**
 * The page's version in its address, `?v=`. A move replaces the entry rather
 * than adding a step, so Back leaves the page instead of walking its versions.
 */
function useAddressVersionStore(): VersionStore {
  const [params, setParams] = useSearchParams();
  const [updatedTo, setUpdatedTo] = useState<number | null>(null);
  const state = { version: versionParam(params.get('v')), updatedTo };
  return {
    state,
    dispatch: (action: VersionAction) => {
      const next = versionReducer(state, action);
      if (next.version !== state.version) {
        setParams(next.version == null ? {} : { v: String(next.version) }, { replace: true });
      }
      setUpdatedTo(next.updatedTo);
    },
  };
}

/**
 * The owner's own HTML file at its `/a/` link: the live file, with comments,
 * in a tab of its own. `?v=` opens a published version, read only.
 *
 * No chat sits beside it, so a comment sent from here starts a turn on its
 * destination (the bound thread, else the one whose agent wrote the file,
 * else a new one) and the card links there. The page reloads on its answer.
 */
export default function OwnerArtifactView({ code, metadata }: {
  code: string;
  metadata: SharedOwnerFileMetadata;
}): React.ReactElement {
  const { t } = useTranslation();
  const { path, name, workspace_id: workspaceId, frame_base: frameBase } = metadata;
  // The record moves with a publish made here or anywhere, so the view reads
  // it rather than the link's answer, which is only where the page started.
  const versionStore = useAddressVersionStore();
  const versionView = useArtifactVersionView(workspaceId, path, versionStore);
  const [reloads, setReloads] = useState(0);
  const reload = () => setReloads((n) => n + 1);
  // No panel here reads the file's bytes to notice an agent's edits: they
  // show once its answer comes, or on Reload page. An answer comes before its
  // turn ends, and the backup, which the frame's route serves until the
  // server is on the file's computer, is made after. This read puts it there.
  const [openedAt] = useState(() => Date.now());
  useAnsweredElsewhere({
    workspaceId, path, threadId: null, readAt: openedAt, onAnswer: () => void readWorkspaceFile(workspaceId, path).catch(() => {}).then(reload),
  });
  const [publishOpen, setPublishOpen] = useState(false);
  const [pdfBusy, setPdfBusy] = useState(false);
  const ui = useCommentUi();
  const ensureArtifact = useEnsureArtifact();

  // No panel on this page, so a linked file opens on its own, as a link does:
  // in this tab, at the section it named, and Back returns here. The section
  // comes as the link's own fragment, already escaped.
  const openLink = (linked: string, fragment: string) => {
    ensureArtifact(workspaceId, targetFor('file', linked)).then(
      (artifact) => window.location.assign(fragment ? `${artifact.url}#${fragment}` : artifact.url),
      () => toast({ description: t('publish:linkFailed'), variant: 'destructive' }),
    );
  };
  const [anchor] = useState(() => {
    try {
      return decodeURIComponent(window.location.hash.slice(1)) || null;
    } catch {
      return null;
    }
  });

  const savePdf = async () => {
    if (pdfBusy) return;
    setPdfBusy(true);
    try {
      await exportServedPdf({
        filePath: path,
        servedUrl: buildServeUrl(frameBase, path),
        // The print fallback opens this page again, never the served URL,
        // which carries the grant.
        openUrl: shareLinkHref(code),
        printHint: t('filePanel:pdfPrintHint'),
        generatingHint: t('filePanel:pdfGenerating'),
      });
    } finally {
      setPdfBusy(false);
    }
  };

  return (
    <div className="share-page">
      {/* Outside the app's shell, so nothing else hears the agent's replies here. */}
      <ThreadLifecycleFeed />
      <ShareTopBar
        name={name}
        actions={(
          <>
            <FileBotChip workspaceId={workspaceId} path={path} bar />
            <CommentTools tabId={VIEW_ID} workspaceId={workspaceId} target={{ kind: 'file', path }} ui={ui} variant="bar" modeDisabled={versionView.version !== null} />
            <ArtifactVersionPicker view={versionView} variant="bar" />
            <ShareTopBarAction icon={RefreshCw} label={t('filePanel:reloadPage')} onClick={reload} />
            <ShareTopBarAction icon={FileDown} label={t('filePanel:saveAsPdf')} onClick={() => void savePdf()} disabled={pdfBusy} />
            <ShareTopBarAction icon={Link2} label={t('filePanel:artifact.publish')} onClick={() => setPublishOpen(true)} />
          </>
        )}
      />
      <PublishDialog open={publishOpen} workspaceId={workspaceId} path={path} onClose={() => setPublishOpen(false)} />
      <div className="share-content">
        <ArtifactFrames
          revision={`r${reloads}`}
          fileName={name}
          workspaceId={workspaceId}
          filePath={path}
          prefix={frameBase}
          view={{ tabId: VIEW_ID, ui, active: true, versionView }}
          onOpenLink={openLink}
          anchor={anchor}
        />
      </div>
    </div>
  );
}
