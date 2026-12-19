import type { ReactNode } from 'react';
import { Plus, SlidersHorizontal, UserRound, Users } from 'lucide-react';
import { useTranslation } from 'react-i18next';

import { useAccount } from '@/hooks/useAccount';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { useWelcomeOffer } from '@/pages/Onboarding/welcome/useWelcomeOffer';

interface GalleryEmptyStateProps {
  /** A search or filter that matched nothing says so; it does not re-pitch the product. */
  isFiltered: boolean;
  /** The search that matched nothing, named back with a way to clear it. */
  query?: string;
  onClearSearch?: () => void;
  onNewWorkspace: () => void;
  personal?: boolean;
  onNewSharedWorkspace?: () => void;
}

/**
 * What the gallery shows in place of cards. With none at all, a dotted panel
 * (the ground DESIGN.md keeps for empty states) says what a workspace is for
 * and how to start one. Its buttons are both secondary: the Chief of Staff's
 * New thread above is the page's one primary action for a new account.
 */
export function GalleryEmptyState({
  isFiltered, query, onClearSearch, onNewWorkspace, personal, onNewSharedWorkspace,
}: GalleryEmptyStateProps) {
  const { t } = useTranslation();
  const welcomeOffer = useWelcomeOffer();

  if (isFiltered) {
    return (
      <div className="flex flex-col items-center gap-2.5 text-center">
        <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
          {query ? t('workspaces:workspace.noWorkspacesMatch', { query }) : t('workspaces:workspace.noWorkspacesFound')}
        </p>
        {query && onClearSearch && (
          <button
            type="button"
            onClick={onClearSearch}
            className="text-sm underline underline-offset-[3px] transition-opacity hover:opacity-80"
            style={{ color: 'var(--color-text-primary)' }}
          >
            {t('workspaces:workspace.clearSearch')}
          </button>
        )}
      </div>
    );
  }

  const welcome = welcomeOffer && (
    <Button variant="outline" size="sm" onClick={() => welcomeOffer.open()} className="gap-2 rounded-lg bg-background px-4">
      <SlidersHorizontal aria-hidden size={16} />
      {t('welcome:onboarding.welcome.entry')}
    </Button>
  );
  if (personal) {
    return (
      <div className="@container">
        <div className={onNewSharedWorkspace ? 'grid gap-4 @min-[40rem]:grid-cols-2' : undefined}>
          <WorkspaceStart
            icon={<UserRound aria-hidden size={22} />}
            title={t('workspaces:sharedWorkspace.personalTitle')}
            description={t('workspaces:sharedWorkspace.personalBody')}
            action={t('workspaces:sharedWorkspace.createPersonal')}
            onCreate={onNewWorkspace}
          >
            {welcome}
          </WorkspaceStart>
          {onNewSharedWorkspace && <SharedStart onCreate={onNewSharedWorkspace} />}
        </div>
      </div>
    );
  }
  return (
    <WorkspaceStart
      title={t('workspaces:workspace.emptyTitle')}
      description={t('workspaces:workspace.emptyDesc')}
      action={t('workspaces:workspace.createWorkspace')}
      onCreate={onNewWorkspace}
    >
      {welcome}
    </WorkspaceStart>
  );
}

export function SharedStart({ onCreate }: { onCreate: () => void }) {
  const { t } = useTranslation();
  const { organizationLabel } = useAccount();
  return (
    <WorkspaceStart
      icon={<Users aria-hidden size={22} />}
      title={t('workspaces:sharedWorkspace.sharedTitle')}
      description={t('workspaces:sharedWorkspace.empty', { organization: organizationLabel })}
      action={t('workspaces:sharedWorkspace.createShared')}
      onCreate={onCreate}
    />
  );
}

function WorkspaceStart({ icon, title, description, action, onCreate, children }: {
  icon?: ReactNode;
  title: string;
  description: string;
  action: string;
  onCreate: () => void;
  children?: ReactNode;
}) {
  return (
    <div className="@container h-full">
      <div className={cn(
        'dot-grid flex h-full flex-col items-center rounded-xl border border-(--color-border-default) bg-(--color-bg-page) text-center',
        icon ? 'px-5 py-8 @min-[49rem]:flex-row @min-[49rem]:gap-5 @min-[49rem]:py-5 @min-[49rem]:text-left' : 'px-6 py-11',
      )}>
        {icon && <div className="mb-3 shrink-0 text-(--color-text-secondary) @min-[49rem]:mb-0">{icon}</div>}
        <div className={cn('mb-5 max-w-md', icon && 'max-w-sm @min-[49rem]:mb-0 @min-[49rem]:max-w-none')}>
          <h2 className="title-font text-[17px] font-semibold text-(--color-text-primary)">{title}</h2>
          <p className="mt-1.5 text-sm leading-relaxed text-(--color-text-secondary) wrap-anywhere">{description}</p>
        </div>
        <div className={cn('mt-auto flex flex-wrap justify-center gap-2.5', icon && '@min-[49rem]:mt-0 @min-[49rem]:ml-auto @min-[49rem]:shrink-0 @min-[49rem]:max-w-xs')}>
          {children}
          <Button variant="outline" size="sm" onClick={onCreate} className="gap-2 rounded-lg px-4">
            <Plus aria-hidden size={16} />
            {action}
          </Button>
        </div>
      </div>
    </div>
  );
}

export default GalleryEmptyState;
