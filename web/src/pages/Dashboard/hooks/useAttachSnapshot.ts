import { useTranslation } from 'react-i18next';
import { useToast } from '@/components/ui/use-toast';
import { authSessionCheck } from '@/lib/authResets';
import { getWidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { ContextBus } from '@/lib/contextBus';

/** Puts a widget, or one of its rows, in the chat's context and says so. */
export function useAttachSnapshot(): (instanceId: string, rowId?: string) => Promise<void> {
  const { t } = useTranslation();
  const { toast } = useToast();
  return async (instanceId, rowId) => {
    const sameSession = authSessionCheck();
    const snapshot = await getWidgetContextSnapshot(instanceId, rowId);
    // A row can take a fetch to load: one that lands after a sign-out or
    // account switch must not reach the next account's chat box.
    if (!sameSession()) return;
    if (!snapshot) {
      toast({
        variant: 'destructive',
        title: t('dashboard:widgets.frame.contextUnavailable'),
        description: t('dashboard:widgets.frame.contextUnavailableHint'),
      });
      return;
    }
    ContextBus.attach(snapshot);
    toast({ title: t('dashboard:widgets.frame.contextAttached'), description: snapshot.label });
  };
}
