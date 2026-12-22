import { useCallback } from 'react';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { dismissPromptSuggestion, usePromptSuggestion } from '@/lib/promptSuggestions';

/** The composer's props for the thread's predicted next message, none for
 *  someone who turned suggestions off. */
export function useSuggestedMessage(threadId: string | undefined) {
  const on = useFeatureEnabled('prompt_suggestions');
  const held = usePromptSuggestion(threadId);
  const onDismissSuggestion = useCallback(() => {
    if (threadId) dismissPromptSuggestion(threadId);
  }, [threadId]);
  return { suggestion: on ? held : null, onDismissSuggestion };
}
