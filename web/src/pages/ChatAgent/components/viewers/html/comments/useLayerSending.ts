import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { useArtifactBinding } from '@/hooks/useArtifact';
import type { ArtifactComment, ArtifactTarget } from '@/types/api';
import type { CommentTarget } from '../../../../utils/api/artifacts';
import { useArtifactCommentSender } from '../../../artifactComments/sendContext';
import type { CommentDestinationProps } from './CommentDestination';
import type { CommentLayerValue } from './commentLayerContext';
import { threadOf, type CommentIntent, type CommentRoute } from '../../../artifactComments/destinations';
import { useCommentSurface } from './commentSurface';
import { useCommentActions } from './useCommentActions';
import { useCommentDestinations, useDraftDestination } from '../../../artifactComments/useCommentDestinations';
import type { CommentUi } from './useCommentUi';

interface LayerSendingOptions {
  workspaceId: string;
  /** What the frame holds, as `targetFor` keys it: its comments are the layer's. */
  doc: ArtifactTarget;
  /** What the comment being written is on, which a link may have led the frame away from. */
  draft: ArtifactTarget;
  ui: CommentUi;
  /** Where the comment being written goes when the owner picked other than the default. */
  to: CommentTarget | null;
  /** The owner picked where it goes; null for the default. */
  onTo: (to: CommentTarget | null) => void;
}

export interface LayerSending {
  /** What the layer's pins and cards share. */
  layer: CommentLayerValue;
  /** Where the comment being written goes for `intent`; null while that is not known. */
  draftRoute: (intent: CommentIntent) => CommentRoute | null;
  /** Its "To:" line. */
  destination: CommentDestinationProps;
}

/**
 * Where the layer's comments go, and the moves that take them there: the
 * "To:" menu, keeping a pick for the whole file, and the writes every pin and card
 * makes. The comment being written goes by its own file's destinations, the
 * pinned ones by the frame's.
 */
export function useLayerSending({ workspaceId, doc, draft, ui, to, onTo }: LayerSendingOptions): LayerSending {
  const { t } = useTranslation();
  const sender = useArtifactCommentSender();
  const beside = threadOf(sender.beside);
  const destinations = useCommentDestinations(workspaceId, doc);
  const { bind, unbind } = useArtifactBinding();
  // The agent is on a comment while a turn runs on the thread beside and the
  // comment went there; a turn on another thread is not one this view hears.
  const runningFor = (comment: ArtifactComment) =>
    sender.running && (comment.thread_id ?? beside) === beside;
  const actions = useCommentActions({ workspaceId, sender, sends: ui.sends, entryId: doc.kind === 'drive' ? doc.path : null });

  const forDraft = useDraftDestination(workspaceId, draft, { to, onTo, anyChat: useCommentSurface().pickAnyChat === true });

  // Binding makes a thread the default for this file's comments: the bot
  // picked for this one, else the thread beside. This one goes there from
  // the start, as a pick, so nothing is left to change when the bind lands
  // and whatever is picked meanwhile stands.
  const { status, choices, bound } = forDraft;
  const chosen = status.kind === 'ready' ? choices.find((c) => c.key === status.selected) : undefined;
  const pickedBot = chosen?.isDefault ? undefined : chosen?.bot;
  const orSay = (failed: string) => ({ onError: () => toast({ description: failed, variant: 'destructive' }) });
  const keepFor = (threadId: string, bot: string | null) => ({
    bot,
    run: () => {
      onTo({ threadId });
      bind.mutate(
        { workspaceId, target: draft, threadId },
        orSay(bot ? t('pageViewer:comments.assignFailed', { bot }) : t('pageViewer:comments.bindFailed')),
      );
    },
  });
  const besideBot = choices.find((c) => c.bot?.thread_id === beside)?.bot;

  // A workspace file is unbound from its header, which nothing else has. This
  // comment leaves with the rest, unless it was picked to go elsewhere.
  const release = bound && draft.kind !== 'file'
    ? {
      bot: bound.bot,
      run: () => {
        if (chosen?.isDefault) onTo(null);
        unbind.mutate(bound.artifactId, orSay(t('filePanel:artifact.unbindFailed')));
      },
    }
    : null;

  return {
    layer: { actions, besideThreadId: beside, destinations, runningFor },
    draftRoute: forDraft.draftRoute,
    destination: {
      choices: forDraft.choices,
      status: forDraft.status,
      onPick: forDraft.onPick,
      keep: pickedBot
        ? keepFor(pickedBot.thread_id, pickedBot.name)
        : forDraft.canBind && beside ? keepFor(beside, besideBot?.name ?? null) : null,
      release,
      search: forDraft.search,
    },
  };
}
