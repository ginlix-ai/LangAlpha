import { User, Settings, LogOut, CreditCard, ChevronRight, Plug, MessageSquareWarning, BookOpen, CircleHelp, Sparkles, History, LifeBuoy, Building2 } from 'lucide-react';
import React, { lazy, useEffect, useMemo, useState } from 'react';
import { useLocation, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useAuth } from '../../contexts/AuthContext';
import { useUser } from '@/hooks/useUser';
import { useAccount } from '@/hooks/useAccount';
import { isPlatformMode } from '@/config/hostMode';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { DOCS_URL, INTEGRATIONS_URL, PLATFORM_URL, SUPPORT_URL } from '@/config/supportLinks';
import { useLocale } from '@/hooks/useLocale';
import type { ReportSubject } from '@/components/report/ReportDialog';
import { useReportsEnabled } from '@/hooks/useReportsEnabled';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { usePortalHost } from '@/components/AccountPortal/PortalHost';
import shellParts from 'virtual:packs/shell';
import { ownerOffered } from '@/packs/offered';
import { useServerPacks } from '@/hooks/useServerPacks';

// Lazy: the menu is on every page and the report form opens from it rarely.
const ReportDialog = lazy(() => import('@/components/report/ReportDialog'));

const MENU_REPORT: ReportSubject = { event: 'user_report', source: 'button' };

/** The documentation site's pages the Help submenu opens; none for a product without one. */
const HELP_ITEMS = DOCS_URL ? [
  { href: `${DOCS_URL}/whats-new/`, icon: Sparkles, labelKey: 'sidebar.whatsNew' },
  { href: `${DOCS_URL}/changelog/`, icon: History, labelKey: 'sidebar.changelog' },
  { href: `${DOCS_URL}/`, icon: BookOpen, labelKey: 'sidebar.documentation' },
] : [];

/** The account console's pages the menu opens; none on a self-hosted build. */
const CONSOLE_ITEMS = [
  { href: PLATFORM_URL, icon: CreditCard, labelKey: 'sidebar.account' },
  { href: INTEGRATIONS_URL, icon: Plug, labelKey: 'sidebar.integrations' },
];

/** What the packs add to this menu, with the pack that adds each. */
const PACK_ITEMS = shellParts.flatMap(({ pack, part }) => (part.accountMenu ?? []).map((item) => ({ pack, ...item })));

/** The sidebar's bottom row: the avatar and name, opening the account menu. */
const AccountMenu: React.FC = () => {
  const navigate = useNavigate();
  const location = useLocation();
  const { logout } = useAuth();
  const { user } = useUser();
  // A work account is told apart from a personal one by its organization,
  // named under the person's own name.
  const { organizationName } = useAccount();
  const { t } = useTranslation();
  const locale = useLocale();
  const [open, setOpen] = useState(false);
  // The menu leads to the account portal, so opening it starts the portal
  // loading: by the time a page of it is picked, it is usually ready.
  const want = usePortalHost()?.want;
  const onOpenChange = (next: boolean) => {
    setOpen(next);
    if (next) want?.();
  };
  const [showLogoutConfirm, setShowLogoutConfirm] = useState(false);
  const [showReport, setShowReport] = useState(false);
  const reportsEnabled = useReportsEnabled();
  const offered = useServerPacks();
  const packItems = PACK_ITEMS.filter(({ pack }) => ownerOffered(pack, offered));

  const avatarUrl = useMemo(() => {
    const url = user?.avatar_url;
    const version = user?.updated_at;
    return url ? `${url}?v=${version}` : null;
  }, [user?.avatar_url, user?.updated_at]);

  const displayName = (user?.display_name as string) || user?.name || '';
  const email = user?.email || '';
  // 'Free' is the default-plan fallback, not a paid tier — flair is reserved
  // for paid plans so it reads as a status signal.
  // isPlatformMode (= HOST_MODE === 'platform') is the canonical gate — OSS
  // builds never render plan flair regardless of what's on the user object.
  const rawPlanDisplayName = isPlatformMode
    ? ((user?.plan_display_name as string | null | undefined) || null)
    : null;
  // A work account's seat is the organization's, so it carries no plan pill.
  const planDisplayName = rawPlanDisplayName && rawPlanDisplayName !== 'Free' && !organizationName ? rawPlanDisplayName : null;
  const initials = useMemo(() => {
    const source = displayName || email;
    if (!source) return '';
    const letters = source
      .split(/[\s@.]+/)
      .filter(Boolean)
      .slice(0, 2)
      // Array.from, not [0]: an emoji or an astral CJK character is two code
      // units, and indexing takes half of one and renders it as U+FFFD.
      .map((s) => Array.from(s)[0]?.toUpperCase() ?? '')
      .join('');
    // Bound the characters, not the parts. Uppercasing can turn one code point
    // into two ('ß' -> 'SS', 'fi' ligature -> 'FI'), so slicing the parts leaves
    // the glyph count to the font: measured in Chromium, "ssner Muller" spelled
    // with an eszett gives SSM at 28.6px inside a 28px disc and clips.
    return Array.from(letters).slice(0, 2).join('');
  }, [displayName, email]);

  const [avatarError, setAvatarError] = useState(false);
  useEffect(() => setAvatarError(false), [avatarUrl]);

  // The portal picks the support channels for the language it is told, and
  // it has no cookie of this app's to read.
  const supportHref = SUPPORT_URL && (locale === 'zh-CN' ? `${SUPPORT_URL}?lang=zh-CN` : SUPPORT_URL);

  const isSettingsActive = location.pathname === '/settings';
  const isTriggerActive = open || isSettingsActive;

  return (
    <>
      <DropdownMenu open={open} onOpenChange={onOpenChange} modal={false}>
        <DropdownMenuTrigger asChild>
          {/* No aria-label here: this row spells the account out, so a fixed
              label would replace what is on screen with something less (WCAG
              2.5.3). The plan reads out for the same reason: it is a tier,
              and this row is where it is stated. */}
          <button
            type="button"
            className="sidebar-account-row"
            data-active={isTriggerActive ? 'true' : undefined}
          >
            {/* Decorative. With no fixed `aria-label`, every descendant is
                exposed, and the initials are a picture of the
                name spelled out beside them: without this the row announces
                "JD John Doe Pro". */}
            <span className="sidebar-account-row-avatar" aria-hidden="true">
              {avatarUrl && !avatarError ? (
                <img
                  src={avatarUrl}
                  alt=""
                  className="sidebar-account-avatar-img"
                  onError={() => setAvatarError(true)}
                />
              ) : initials ? (
                <span className="sidebar-account-initials">{initials}</span>
              ) : (
                <User className="sidebar-account-icon" />
              )}
            </span>
            {organizationName ? (
              <span className="sidebar-account-row-text">
                <span className="sidebar-account-row-name">
                  {displayName || email || t('account.menuLabel', 'Account menu')}
                </span>
                <span className="sidebar-account-row-org">{organizationName}</span>
              </span>
            ) : (
              <span className="sidebar-account-row-name">
                {displayName || email || t('account.menuLabel', 'Account menu')}
              </span>
            )}
            {planDisplayName && (
              <span className="sidebar-account-row-plan">
                {planDisplayName}
              </span>
            )}
          </button>
        </DropdownMenuTrigger>

        <DropdownMenuContent
          side="top"
          align="start"
          sideOffset={8}
          // The panel is an extension of the row it came from, so it takes that
          // row's width rather than a number of its own: the row is inset 10px
          // inside the sidebar, so any fixed width lines up on the left
          // (align="start") and misses on the right.
          className="w-(--radix-dropdown-menu-trigger-width)"
        >
          {/* The row already carries the avatar and the name, so the menu
              repeats neither. The email is what the row does not show. */}
          {email && (
            <div
              className="px-2.5 pt-1 pb-1.5 text-xs truncate"
              style={{ color: 'var(--color-text-tertiary)' }}
            >
              {email}
            </div>
          )}

          {/* Information, not an action: which organization this account
              belongs to, for someone who also holds a personal one. */}
          {organizationName && (
            <>
              <div className="flex items-start gap-2 px-2.5 py-1.5">
                <Building2 aria-hidden="true" className="h-4 w-4 mt-0.5 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
                <div className="min-w-0 flex flex-col">
                  <span className="text-sm truncate" style={{ color: 'var(--color-text-primary)' }}>{organizationName}</span>
                  <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('organization.yourOrganization')}</span>
                </div>
              </div>
              <DropdownMenuSeparator />
            </>
          )}

          {CONSOLE_ITEMS.map(({ href, icon: Icon, labelKey }) => href && (
            <DropdownMenuItem key={labelKey} asChild>
              <a href={href} className="flex items-center gap-2">
                <Icon className="h-4 w-4" style={{ color: 'var(--color-accent-light)' }} />
                <span className="flex-1" style={{ color: 'var(--color-text-primary)' }}>
                  {t(labelKey)}
                </span>
              </a>
            </DropdownMenuItem>
          ))}

          {packItems.map(({ pack, id, to, icon: Icon, labelKey }) => (
            <DropdownMenuItem key={`${pack}.${id}`} onSelect={() => navigate(to)}>
              <Icon className="h-4 w-4" />
              {t(labelKey)}
            </DropdownMenuItem>
          ))}

          <DropdownMenuItem onSelect={() => navigate('/settings')}>
            <Settings className="h-4 w-4" />
            {t('sidebar.settings', 'Settings')}
          </DropdownMenuItem>

          {(HELP_ITEMS.length > 0 || reportsEnabled || supportHref) && (
            <DropdownMenuSub>
              <DropdownMenuSubTrigger>
                <CircleHelp className="h-4 w-4" />
                <span className="flex-1">{t('sidebar.help', 'Help')}</span>
                <ChevronRight className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
              </DropdownMenuSubTrigger>
              <DropdownMenuSubContent>
                {/* A new tab in every build: the desktop shell hands a window.open to
                    the system browser, so the site never loads inside the app window. */}
                {HELP_ITEMS.map(({ href, icon: Icon, labelKey }) => (
                  <DropdownMenuItem key={labelKey} asChild>
                    <a href={href} target="_blank" rel="noopener noreferrer" className="flex items-center gap-2">
                      <Icon className="h-4 w-4" />
                      <span className="flex-1">
                        {t(labelKey)}
                        <span className="sr-only"> {t('sidebar.opensInNewTab')}</span>
                      </span>
                    </a>
                  </DropdownMenuItem>
                ))}
                {HELP_ITEMS.length > 0 && (reportsEnabled || supportHref) && <DropdownMenuSeparator />}
                {reportsEnabled && (
                  <DropdownMenuItem onSelect={() => setShowReport(true)}>
                    <MessageSquareWarning className="h-4 w-4" />
                    {t('report.menuItem')}
                  </DropdownMenuItem>
                )}
                {supportHref && (
                  <DropdownMenuItem asChild>
                    <a href={supportHref} className="flex items-center gap-2">
                      <LifeBuoy className="h-4 w-4" />
                      <span className="flex-1">{t('sidebar.contactSupport')}</span>
                    </a>
                  </DropdownMenuItem>
                )}
              </DropdownMenuSubContent>
            </DropdownMenuSub>
          )}

          <DropdownMenuSeparator />

          <DropdownMenuItem
            variant="destructive"
            onSelect={() => setShowLogoutConfirm(true)}
          >
            <LogOut className="h-4 w-4" />
            {t('account.logout', 'Log out')}
          </DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu>

      <ConfirmDialog
        open={showLogoutConfirm}
        title={t('account.logout', 'Log out')}
        message={t('account.logoutConfirmMsg', 'Are you sure you want to log out?')}
        confirmLabel={t('account.logout', 'Log out')}
        onConfirm={() => {
          logout();
          setShowLogoutConfirm(false);
        }}
        onOpenChange={setShowLogoutConfirm}
      />

      {reportsEnabled && (
        <MountOnceOpen open={showReport}>
          <ReportDialog open={showReport} onOpenChange={setShowReport} subject={MENU_REPORT} />
        </MountOnceOpen>
      )}
    </>
  );
};

export default AccountMenu;
